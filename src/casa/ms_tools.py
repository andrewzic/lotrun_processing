import glob
import os
import shutil
import sys
import re
from typing import List
from datetime import datetime
try:
    from casaconfig import config
    config.nologfile = True
    config.logfile = "/dev/null"
except Exception:
    try:
        import casaconfig
        casaconfig.logfile = "/dev/null"
    except Exception:
        pass

def is_protected_ms_path(path: str) -> bool:
    """
    Return True if path points to a protected artefact that automatic cleanup
    must never delete: ``*.uvfits``, ``continuum_images/``, ``caltables*``,
    or ``native_combined/``.
    """
    norm = os.path.normpath(path)
    base = os.path.basename(norm)
    if base.lower().endswith(".uvfits"):
        return True
    parts = [p for p in norm.split(os.sep) if p and p != "."]
    for part in parts:
        if part in ("continuum_images", "native_combined") or part.startswith("caltables"):
            return True
    return False


def verify_ms_nonempty(ms_path: str) -> bool:
    """
    Return True if ``ms_path`` is an existing directory containing a non-empty
    ``table.dat`` file.
    """
    if not os.path.isdir(ms_path):
        return False
    table_dat = os.path.join(ms_path, "table.dat")
    try:
        return os.path.isfile(table_dat) and os.path.getsize(table_dat) > 0
    except OSError:
        return False


def remove_ms_safely(msname: str, ignore_errors: bool = False) -> None:
    """
    Remove a measurement set directory and its associated .flagversions directory if they exist.
    Symlinks (including dangling symlinks and symlinks to directories) are unlinked only;
    their targets are never modified or recursively removed.
    """
    for path in (msname, f"{msname}.flagversions"):
        if os.path.islink(path):
            if ignore_errors:
                try:
                    os.unlink(path)
                except Exception:
                    pass
            else:
                print(f"Unlinking symlink: {path}")
                os.unlink(path)
        elif os.path.exists(path):
            if os.path.isdir(path):
                if ignore_errors:
                    shutil.rmtree(path, ignore_errors=True)
                else:
                    print(f"Removing directory: {path}")
                    shutil.rmtree(path)
            else:
                if ignore_errors:
                    try:
                        os.remove(path)
                    except Exception:
                        pass
                else:
                    print(f"Removing file: {path}")
                    os.remove(path)


def delete_previous_ms_safely(
    msname: str,
    output_ms: str,
    ignore_errors: bool = False,
) -> bool:
    """
    Delete superseded input MS (and its ``.flagversions``) only after verifying
    that ``output_ms`` exists and is non-empty, and never touching protected paths
    or symlink targets.

    Returns True if removal was performed, False if skipped for safety.
    """
    if os.path.abspath(msname) == os.path.abspath(output_ms):
        print(f"WARN: Refusing to delete input because it matches output: {msname}")
        return False
    if is_protected_ms_path(msname):
        print(f"WARN: Refusing to delete protected path: {msname}")
        return False
    if not verify_ms_nonempty(output_ms):
        raise RuntimeError(
            f"Output MS missing or empty; refusing to delete input '{msname}': '{output_ms}'"
        )
    remove_ms_safely(msname, ignore_errors=ignore_errors)
    return True

# Common CASA ensure functions
def ensure_casa_applycal() -> bool:
    try:
        from casatasks import applycal  # noqa: F401
        return True
    except Exception as e:
        print(f"ERROR: casatasks.applycal not available: {e}", file=sys.stderr)
        return False

def ensure_casa_flagdata() -> bool:
    try:
        from casatasks import flagdata  # noqa: F401
        return True
    except Exception as e:
        print(f"ERROR: casatasks.flagdata not available: {e}", file=sys.stderr)
        return False

def ensure_casa_concat():
    try:
        from casatasks import concat  # noqa: F401
        return True
    except Exception as e:
        print(f"ERROR: casatasks.concat not available: {e}", file=sys.stderr)
        return False

def ensure_casatasks() -> bool:
    try:
        from casatasks import applycal, uvsub, split  # noqa: F401
        return True
    except Exception as e:
        print(f"ERROR: casatasks.applycal, uvsub, split not available: {e}", file=sys.stderr)
        return False

def parse_ms_filename(path: str) -> dict:
    """
    Parse pipeline ms filenames.
    """
    fname = os.path.basename(path)
    info = {
        "field": "",
        "sbid": "",
        "beam": "",
        "scan_id": "",
    }

    m_field_prefix = re.match(r'^(?P<field>[^.]+)\.', fname)
    if m_field_prefix:
        info["field"] = m_field_prefix.group("field")

    m_sbid = re.search(r'(SB\d{5,})', fname)
    if m_sbid:
        info["sbid"] = m_sbid.group(1)

    m_beam = re.search(r'(beam\d+)', fname)
    if m_beam:
        info["beam"] = m_beam.group(1)

    m_scan = re.search(r'(\d{14})', fname)
    if m_scan:
        info["scan_id"] = m_scan.group(1)
    else:
        # Catch "combined" scan directories (e.g. cont_combined, native_combined)
        m_combined = re.search(r'(\w+_combined)', fname)
        if m_combined:
            info["scan_id"] = m_combined.group(1)

    return info

# Common utilities
def _ms_nrows(ms_path: str) -> int:
    """Return the number of rows in the main table of a Measurement Set."""
    from casatools import table
    tb = table()
    try:
        tb.open(ms_path)
        n = tb.nrows()
    finally:
        try:
            tb.close()
        except Exception:
            pass
    return int(n)

def find_ms_files(data_root: str, sbid: str, pattern: str, beam: int) -> list:
    """
    Find measurement sets using a format string pattern under data_root/sbid.
    The pattern may include {beam:02d}.
    """
    root = os.path.join(data_root, sbid)
    print(f"Searching for MS files in '{root}' with pattern '{pattern}', beam='{beam}'")
    pat = os.path.join(root, pattern.format(beam=beam))
    print(f"Found the following ms files:\n {glob.glob(pat)}")
    return sorted(glob.glob(pat))

# Specific to applycal
def find_caltables(data_root: str, sbid: str, cal_dir: str, beam: int, extension: str="B0") -> List[str]:
    """
    Find calibration tables for the specified beam and extension.

    For initial bandpass calibration (extension == "B0"):
      1. Prefers full per-channel continuum bandpass solutions from CASDA CalibrationTables.
         If an existing converted continuum table (contCal.*beam{beam:02d}*.B0) exists, uses it.
         If a raw continuum bandpass table (calparameters.*_bp.*.tab) exists, converts it
         on-the-fly to contCal.<sbid>.beam{beam:02d}.B0 and uses it.
      2. If no continuum solutions are found, falls back to native CRACO calibration tables
         in cal_dir (e.g. CRACO-Calibration-Tables-<sbid> or cal/).

    For selfcal gain tables (e.g. extension == "G*", "G1", etc.):
      Searches directly in data_root/sbid/cal_dir.
    """
    root = os.path.join(data_root, sbid, cal_dir)

    if extension == "B0":
        # 1. Check for already-converted continuum bandpass tables
        search_dirs = [
            os.path.join(data_root, sbid, "CalibrationTables"),
            os.path.join(data_root, sbid, "cal_cont"),
            os.path.join(data_root, sbid, "casda", "CalibrationTables"),
        ]
        for sdir in search_dirs:
            if os.path.isdir(sdir):
                cont_matches = sorted(glob.glob(os.path.join(sdir, f"contCal*beam{beam:02d}*.B0")))
                if cont_matches:
                    print(f"Beam {beam:02d}: using continuum bandpass table: {cont_matches[0]}")
                    return [cont_matches[0]]

        # 2. Check if a raw continuum bandpass table exists to convert on the fly
        try:
            try:
                from convert_bp_to_casa import (
                    find_continuum_bandpass_table,
                    find_template_b0,
                    convert_continuum_bp_to_casa,
                )
            except ImportError:
                from src.casa.convert_bp_to_casa import (
                    find_continuum_bandpass_table,
                    find_template_b0,
                    convert_continuum_bp_to_casa,
                )

            cont_tab = find_continuum_bandpass_table(data_root, sbid, cal_dir)
            if cont_tab:
                template_b0 = find_template_b0(data_root, sbid, beam=beam, cal_dir=cal_dir)
                if template_b0:
                    out_dir = os.path.join(data_root, sbid, "CalibrationTables")
                    os.makedirs(out_dir, exist_ok=True)
                    out_b0 = os.path.join(out_dir, f"contCal.{sbid}.beam{beam:02d}.B0")
                    print(f"Beam {beam:02d}: found continuum bandpass table {cont_tab}; converting on the fly -> {out_b0}")
                    convert_continuum_bp_to_casa(
                        cont_bp_tab_path=cont_tab,
                        template_b0_path=template_b0,
                        output_b0_path=out_b0,
                        beam=beam,
                        clobber=False,
                        verbose=True
                    )
                    return [out_b0]
                else:
                    print(f"WARN: Found continuum bandpass {cont_tab} but no template B0 found. Falling back to CRACO caltables.")
        except Exception as e:
            print(f"WARN: Error during on-the-fly continuum bandpass conversion for beam {beam:02d}: {e}. Falling back to CRACO caltables.")

        # 3. Fallback to native CRACO calibration tables
        print(f"INFO: No continuum bandpass solutions found for {sbid}; falling back to CRACO calibration tables.")

    # Search in cal_dir
    matches = sorted(glob.glob(os.path.join(root, f"*beam{beam:02d}*.{extension}")))
    if extension == "G*":
        g_re = re.compile(r"\.G(\d+)$")
        indexed = []
        for m in matches:
            if not os.path.isdir(m):
                continue
            hit = g_re.search(os.path.basename(m.rstrip("/")))
            if hit:
                indexed.append((int(hit.group(1)), m))
        indexed.sort(key=lambda pair: (pair[0], pair[1]))
        matches = [p for _, p in indexed]
    if not matches:
        # Also check fallback locations for CRACO tables
        fallback_dirs = [
            os.path.join(data_root, sbid, f"CRACO-Calibration-Tables-{sbid}"),
            os.path.join(data_root, sbid, "cal"),
            os.path.join(data_root, sbid, "casda", f"CRACO-Calibration-Tables-{sbid}"),
        ]
        for fdir in fallback_dirs:
            if os.path.isdir(fdir) and fdir != root:
                fallback_matches = sorted(glob.glob(os.path.join(fdir, f"*beam{beam:02d}*.{extension}")))
                if fallback_matches:
                    print(f"Beam {beam:02d}: found cal table in fallback directory: {fallback_matches[0]}")
                    return [fallback_matches[0]]

        raise FileNotFoundError(
            f"No cal table found in '{root}' or fallbacks for beam {beam:02d} matching '*beam{beam:02d}*.{extension}'"
        )
    return matches

def validate_and_clean_ms(msname: str, outputvis: str, delete_previous: bool=True) -> bool:
    # Basic existence and non-empty table.dat check
    if not verify_ms_nonempty(outputvis):
        raise RuntimeError(f"Output MS missing or empty: {outputvis}")

    # Validate row counts (must match)
    old_rows = _ms_nrows(msname)
    new_rows = _ms_nrows(outputvis)
    print(f"Row count check: old={old_rows} new={new_rows}")

    if new_rows != old_rows:
        raise RuntimeError(
            f"Row count mismatch after split: {msname} has {old_rows}, {outputvis} has {new_rows}"
        )

    # Optional additional size heuristic (can be enabled if desired)
    # total_size_bytes = _dir_size_bytes(outputvis)  # implement if you want size checks

    # Delete previous generation MS only after successful validation
    if delete_previous:
        try:
            delete_previous_ms_safely(msname, outputvis)
        except Exception as e:
            # fail the whole task if deletion has filesystem hiccups
            raise RuntimeError(f"ERROR: Failed to remove {msname}: {e}")

    return True

def determine_highest_extension(caltables):
    """Determine the highest numbered gaintable extension from the list of caltables."""
    extensions = []
    for cal in caltables:
        basename = os.path.basename(cal)
        parts = basename.split('.')
        if len(parts) > 1:
            ext = parts[-1]
            extensions.append(ext)
    
    max_num = -1
    max_ext = None
    for ext in extensions:
        if len(ext) > 1 and ext[0].isalpha() and ext[1:].isdigit():
            num = int(ext[1:])
            if num > max_num:
                max_num = num
                max_ext = ext
    return max_ext if max_ext else "B0"

def get_timebin(msname: str) -> float:
    """
    Get the timebin of the MS from the INTERVAL column.
    """
    import numpy as np
    from casatools import table
    tb = table()
    tb.open(msname)
    try:
        intervals = tb.getcol('INTERVAL')
        timebin = float(np.median(intervals))
    except Exception:
        # Fallback to TIME if INTERVAL is somehow missing
        times = tb.getcol('TIME')
        times = np.sort(np.unique(times))
        if len(times) > 1:
            timebin = float(np.median(np.diff(times)))
        else:
            timebin = 1.0
    finally:
        tb.close()

    return timebin

def run_applycal(
    msname: str,
    caltables: List[str],
    delete_previous: bool = False,
    output_extension: str = None,
    applymode: str = "calflag",
    interp: str = None,
) -> str:
    """
    Apply a calibration table to 'msname' and split the corrected data to a new MS
    labelled with '.cal{extension}.ms' where extension is determined from the highest
    numbered gaintable applied. If validation succeeds, delete the previous
    generation MS ('msname') to control disk usage.

    Returns:
        The path to the newly created output MS.
    """
    print(f"Applying cal: {caltables} -> {msname}")
    
    # determine extension based on highest numbered gaintable applied, e.g. .calG6 if G6 is highest, or .calB0 if only B0 applied
    if output_extension is not None:
        extension = output_extension
    else:
        extension = determine_highest_extension(caltables)
    
    if interp is not None:
        interp_mode = interp
    elif extension == "B0":
        interp_mode = "nearest,linear"
    else:
        interp_mode = "linear,nearest"
    from casatasks import applycal, split, cvel
    from casatools import table

    def _table_nspw(tb_path: str, col: str = "SPECTRAL_WINDOW_ID") -> int:
        tb = table()
        tb.open(tb_path)
        try:
            vals = tb.getcol(col)
            return len(set(int(v) for v in vals)) if len(vals) > 0 else 1
        finally:
            tb.close()

    def _ms_nspw(ms_path: str) -> int:
        tb = table()
        tb.open(os.path.join(ms_path, "SPECTRAL_WINDOW"))
        try:
            return int(tb.nrows())
        finally:
            tb.close()

    cal_nspws = [_table_nspw(ct) for ct in caltables]
    max_cal_nspw = max(cal_nspws) if cal_nspws else 1
    vis_nspw = _ms_nspw(msname)

    # Check output path early so we fail fast on bad naming
    output_extension = f".cal{extension}.ms"
    if "cal" in msname:
        outputvis = re.sub(r'\.cal(?:B0|G\d+)\.ms', output_extension, msname)
    else:
        outputvis = msname.replace(".ms", output_extension)
    if outputvis == msname:
        raise ValueError(f"Output measurement set name {outputvis} matches input {msname} ya nong.")

    if max_cal_nspw > 1 and vis_nspw == 1:
        # Multi-SPW caltables (e.g. selfcal G1..G7 solved with SC_NSPWS=4) on a 1-SPW MS:
        # split MS -> max_cal_nspw SPWs, apply with proper spwmap for any 1-SPW tables (e.g. G0),
        # then combine back to 1 SPW and restore FEED/SOURCE tables.
        print(
            f"[{datetime.now().isoformat()}] Detected multi-SPW caltables (nspws={cal_nspws}) "
            f"for 1-SPW MS {msname}; splitting to {max_cal_nspw} SPWs before applycal"
        )
        ms_multispw = split_to_nspws(msname, max_cal_nspw)
        spwmap = []
        for n in cal_nspws:
            if n == 1:
                spwmap.append([0] * max_cal_nspw)
            elif n == max_cal_nspw:
                spwmap.append([])
            else:
                raise ValueError(
                    f"Incompatible SPW count {n} in caltable list {caltables} (expected 1 or {max_cal_nspw})."
                )
        print(
            f"[{datetime.now().isoformat()}] applycal (multi-spw): vis={ms_multispw}, "
            f"gaintables={caltables}, spwmap={spwmap}, applymode={applymode}, interp={interp_mode}"
        )
        applycal(
            vis=ms_multispw,
            gaintable=caltables,
            spwmap=spwmap,
            gainfield=[""] * len(caltables),
            interp=[interp_mode] * len(caltables),
            applymode=applymode,
            calwt=False,
        )

        ms_corrected_1spw = ms_multispw.replace(f".{max_cal_nspw}spw.ms", ".1spw.ms")
        remove_ms_safely(ms_corrected_1spw)
        print(f"[{datetime.now().isoformat()}] Combining multi-SPW MS back to 1 SPW: {ms_corrected_1spw}")
        cvel(
            vis=ms_multispw,
            outputvis=ms_corrected_1spw,
            mode="channel_b",
            nchan=-1,
            start=0,
            width=1,
        )

        print(f"[{datetime.now().isoformat()}] Overwriting FEED and SOURCE tables from {msname} to {ms_corrected_1spw} to prevent corruption")
        for ms_table in ("FEED", "SOURCE"):
            src_table = os.path.join(msname, ms_table)
            dest_table = os.path.join(ms_corrected_1spw, ms_table)
            if os.path.exists(src_table):
                if os.path.isdir(dest_table):
                    shutil.rmtree(dest_table)
                tb_orig = table()
                tb_orig.open(src_table)
                tb_orig.copy(newtablename=dest_table)
                tb_orig.close()

        remove_ms_safely(outputvis)
        print(f"splitting corrected 1-SPW data from ms {ms_corrected_1spw} to {outputvis}")
        split(vis=ms_corrected_1spw, outputvis=outputvis, datacolumn="corrected")
        remove_ms_safely(ms_multispw, ignore_errors=True)
        remove_ms_safely(ms_corrected_1spw, ignore_errors=True)
    else:
        print(f"applying caltables {caltables} to ms {msname} (applymode={applymode}, interp={interp_mode})")
        applycal(
            vis=msname,
            gaintable=caltables,
            gainfield=[""] * len(caltables),
            interp=[interp_mode] * len(caltables),
            applymode=applymode,
            calwt=False,
        )
        remove_ms_safely(outputvis)
        print(f"splitting corrected data from ms {msname} to {outputvis}")
        split(vis=msname, outputvis=outputvis, datacolumn="corrected")

    success = validate_and_clean_ms(msname, outputvis, delete_previous=delete_previous)

    print(f"Completed applycal+split: {outputvis}")
    return outputvis

def run_clearcal(msname: str):
    """Clear calibration scratch columns (MODEL_DATA, CORRECTED_DATA) in a Measurement Set."""
    from casatasks import clearcal
    print(f"Clearing calibration columns in {msname}")
    clearcal(vis=msname)

# From unflag
def run_unflag(msname: str):
    from casatasks import flagdata
    print(f"Unflagging all flags -> {msname}")
    flagdata(vis=msname, mode='unflag', action='apply', flagbackup=False)

def run_quack(msname: str, quackinterval: float = 20.0):
    """Flag the first and last `quackinterval` seconds of each scan in a Measurement Set."""
    from casatasks import flagdata
    print(f"Quack flagging {quackinterval}s at scan edges -> {msname}")

    flagdata(
        vis=msname,
        mode='quack',
        quackinterval=quackinterval,
        quackmode='beg'
    )

    flagdata(
        vis=msname,
        mode='quack',
        quackinterval=quackinterval,
        quackmode='endb'
    )

# From flagouter
def run_flag_outer_antennas(msname: str):
    from casatasks import flagdata
    print(f"Flagging outer antennas (id > 23) -> {msname}")
    # Flag antennas 24 through 35 (assuming 36-element array with antennas 0-35)
    flagdata(vis=msname, mode='manual', antenna='24~35', action='apply', flagbackup=False)


def run_beam_ms_cli(
    *,
    description: str,
    default_pattern: str,
    ensure_fn,
    runner_fn,
    skip_tar: bool = False,
    argv: list[str] | None = None,
) -> int:
    """Shared CLI driver for single-action per-beam CASA Measurement Set operations."""
    import argparse

    parser = argparse.ArgumentParser(description=description)
    parser.add_argument("--sbid", required=True, help="Scheduling Block ID, e.g., SB82418")
    parser.add_argument("--data-root", default="data", help="Root directory containing data/<SBID>")
    parser.add_argument(
        "--pattern",
        default=default_pattern,
        help="Relative glob under data-root/SBID (format string with {beam:02d})",
    )
    parser.add_argument("--beam", type=int, help="Single beam index to process (0..35)")
    parser.add_argument("--beams", default="all", help='Comma-separated list (e.g., "0,5,12") or "all" for 0..35')
    parser.add_argument("--dry-run", action="store_true", help="List planned operations without executing CASA")
    args = parser.parse_args(argv)

    if args.beam is not None:
        beams = [int(args.beam)]
    elif args.beams == "all":
        beams = list(range(0, 36))
    else:
        beams = [int(x) for x in args.beams.split(",")]

    if not args.dry_run and not ensure_fn():
        return 1

    for beam in beams:
        ms_list = find_ms_files(args.data_root, args.sbid, args.pattern, int(beam))
        if not ms_list:
            print(
                f"WARN: No MS found under '{args.data_root}/{args.sbid}' "
                f"for beam {beam:02d} with pattern '{args.pattern}'"
            )
            continue
        for msname in ms_list:
            if skip_tar and msname.endswith(".ms.tar"):
                print(f"SKIP: {msname} is a .ms.tar archive (extract before running)")
                continue
            print(f"  MS: {msname}")
            if not args.dry_run:
                runner_fn(msname)
    return 0

# From average
def strip_scanid_from_path(ms_path: str, sbid: str, out_root: str, out_subdir: str | None = None ) -> str:
    """
    From an input path like:
      data/SB77974/20251015072402/cracoData.LTR_1733-2344.SB77974.beam17.20251015072402.avg.ms
    produce:
      <out_root>/SB77974/cracoData.LTR_1733-2344.SB77974.beam17.avg.ms
    """
    # Split into directory and filename
    d, fname = os.path.split(ms_path)

    # Remove the immediate scanid directory if it is a 14-digit datetime
    parts = d.split(os.sep)
    if len(parts) >= 2 and re.fullmatch(r"\d{14}", parts[-1]):
        d_without_scanid = os.sep.join(parts[:-1])
    else:
        d_without_scanid = d

    # Remove .<14digits>. from filename (e.g., ".20251015072402.")
    fname_clean = re.sub(r"\.(\d{14})\.", ".", fname)

    # Place output under out_root/SBID
    out_dir = os.path.join(out_root, sbid)
    if out_subdir is not None:
        out_dir = os.path.join(out_dir, out_subdir)
    os.makedirs(out_dir, exist_ok=True)
    return os.path.join(out_dir, fname_clean)

    
def do_concat(msnames: list, output_path: str, timebin: str | None = None):
    """Concatenate MSes and optionally regrid to a uniform time/frequency grid.

    After concat the constituent scans may be non-contiguous or have
    slightly different time/frequency stamps.  When *timebin* is given,
    ``mstransform`` is run to resample everything onto a regular grid.

    Note: mstransform cannot synthesise new rows for true data gaps
    (e.g. missing integrations between scans).  Any such gaps will
    simply be absent in the output rather than filled with zeros.
    Gap-filling with zeroed, flagged rows requires a bespoke post-processing
    step (to be added separately).

    Args:
        msnames:     List of input Measurement Set paths.
        output_path: Path for the concatenated output MS.
        timebin:     If given (e.g. ``'10s'``), run mstransform with
                     timeaverage to enforce a uniform time grid.
                     Set to None (default) to skip regridding.
    """
    import os
    import shutil
    from casatasks import concat, mstransform
    from casatools import table as tb
    
    # for each ms, get the scan id from the filename and edit the SCAN_NUMBER column to the scan id
    for msname in msnames:
        scan_id = int(parse_ms_filename(msname)["scan_id"])
        tb_tool = tb()
        tb_tool.open(msname, nomodify=False)
        
        # putcol typically requires an array of the correct shape
        scan_col = tb_tool.getcol("SCAN_NUMBER")
        scan_col[:] = scan_id
        tb_tool.putcol("SCAN_NUMBER", scan_col)
        
        tb_tool.close()
        print(f"Set SCAN_NUMBER of {msname} to {scan_id}")
        
    print(f"Concatenating {len(msnames)} MS -> {output_path}")
    concat(msnames, concatvis=output_path, timesort=True)

    if timebin is not None:
        tmp_path = output_path.rstrip("/") + "_regrid_tmp"
        print(f"Regridding to uniform time grid (timebin={timebin}) -> {output_path}")
        mstransform(
            vis=output_path,
            outputvis=tmp_path,
            timeaverage=True,
            timebin=timebin,
            keepflags=True,       # preserve existing flags
            datacolumn="all",
        )
        shutil.rmtree(output_path)
        shutil.move(tmp_path, output_path)
        print(f"Regrid complete: {output_path}")

def do_average(msname: str, outputvis: str, timebin: str='9.90s'):
    from casatasks import mstransform
    print(f"averaging {msname} -> {outputvis}")
    remove_ms_safely(outputvis)
    mstransform(vis=msname, outputvis=outputvis, timeaverage=True, timebin=timebin, datacolumn='all')

# From selfcal
def has_model_column(ms):
    # Use casatools.table to check columns
    try:
        from casatools import table
        tb = table()
        tb.open(ms)
        cols = tb.colnames()
        tb.close()
        return "MODEL_DATA" in cols
    except Exception:
        return False

def solve_gain_phase(ms, caltable, solint, args):
    from casatasks import gaincal
    print(f"[{datetime.now().isoformat()}] gaincal: vis={ms}, caltable={caltable}, solint={solint}, calmode='{args.calmode}'")
    gaincal(
        vis=ms,
        caltable=caltable,
        field=args.field,
        spw=args.spw,
        solint=solint,
        combine=args.combine,
        refant=args.refant,
        minsnr=args.minsnr,
        gaintype="G",
        calmode=args.calmode,
        parang=args.parang,
        uvrange=args.uvrange
    )


def plot_solutions(caltable: str, figfile_base: str, *, coloraxis: str = "antenna"):
    """
    Plot calibration solutions using plotms.
    Saves phase-vs-time and amplitude-vs-time PNGs next to ``caltable``.
    """
    try:
        from casaplotms import plotms  # CASA 6 plotms interface
    except Exception as e:
        # Some packaged CASA expose plotms via casatasks; try that path too
        try:
            from casatasks import plotms  # fallback
        except Exception:
            raise RuntimeError(f"plotms is not available in this CASA build: {e}")

    # 1) Phase vs Time
    phase_png = f"{figfile_base}.phase.png"
    plotms(
        vis=caltable,          # plotms accepts calibration tables as 'vis'
        xaxis="time",
        yaxis="phase",
        coloraxis=coloraxis,
        showgui=False,
        plotfile=phase_png,
        overwrite=True
    )

    # 2) Amplitude vs Time
    amp_png = f"{figfile_base}.amp.png"
    plotms(
        vis=caltable,
        xaxis="time",
        yaxis="amp",
        coloraxis=coloraxis,
        showgui=False,
        plotfile=amp_png,
        overwrite=True
    )

    print(f"Saved plots:\n  {phase_png}\n  {amp_png}")

    
def apply_gain(old_ms, new_ms, gaintables, args):
    from casatasks import applycal, split
    print(f"[{datetime.now().isoformat()}] applycal: vis={old_ms}, gaintable={gaintables}")
    applycal(
        vis=old_ms,
        field=args.field,
        spw=args.spw,
        gaintable=gaintables,
        gainfield=[""] * len(gaintables),
        interp=["linear,nearest"] * len(gaintables),
        calwt=[args.apply_calwt.lower() == "true"] * len(gaintables),
        parang=args.parang,
        flagbackup=True
    )
    remove_ms_safely(new_ms)
    print(f"[{datetime.now().isoformat()}] split: vis={old_ms}, outputvis={new_ms}, datcolumn='corrected'")
    split(vis=old_ms, outputvis=new_ms, datacolumn="corrected")

def run_uvsub(msname: str, out_prefix: str = "uvsub", delete_previous: bool = False) -> None:
    from casatasks import uvsub, split
    outputvis = msname.replace(".ms", f".{out_prefix}.ms")
    print(f"Running uvsub: {msname} -> {outputvis}")
    uvsub(vis=msname)
    remove_ms_safely(outputvis)
    split(vis=msname, outputvis=outputvis, datacolumn="corrected")
    if delete_previous:
        validate_and_clean_ms(msname, outputvis, delete_previous=True)

def split_to_nspws(old_ms: str, nspws: int) -> str:
    """Split old_ms into nspws spectral windows."""
    from casatasks import mstransform
    old_ms_multispw = old_ms.replace(".ms", f".{nspws}spw.ms")
    if os.path.exists(old_ms_multispw):
        print(f"[{datetime.now().isoformat()}] Removing existing temporary multi-SPW MS: {old_ms_multispw}")
        remove_ms_safely(old_ms_multispw)

    print(f"[{datetime.now().isoformat()}] Splitting {old_ms} to {nspws} SPWs: {old_ms_multispw}")
    mstransform(
        vis=old_ms,
        outputvis=old_ms_multispw,
        regridms=True,
        nspw=nspws,
        mode="channel_b",
        datacolumn="all",
        combinespws=False,
        nchan=-1,
        start=0,
        width=1,
        chanbin=1,
        createmms=False,
    )
    return old_ms_multispw

def apply_gain_and_combine(old_ms_multispw: str, old_ms: str, new_ms: str, caltable: str, args) -> None:
    """Apply caltable, combine back to 1 SPW, restore FEED/SOURCE sub-tables, split to new_ms, and clean up."""
    from casatasks import applycal, cvel, split
    from casatools import table

    # Apply calibration to the split multi-SPW MS
    print(f"[{datetime.now().isoformat()}] applycal (multi-spw): vis={old_ms_multispw}, gaintable={caltable}")
    applycal(
        vis=old_ms_multispw,
        field=args.field,
        spw=args.spw,
        gaintable=[caltable],
        gainfield=[""],
        interp=["linear,nearest"],
        calwt=[args.apply_calwt.lower() == "true"],
        parang=args.parang,
        flagbackup=True
    )

    old_ms_corrected_1spw = old_ms_multispw.replace(f".{args.nspws}spw.ms", ".1spw.ms")
    if os.path.exists(old_ms_corrected_1spw):
        print(f"[{datetime.now().isoformat()}] Removing existing temporary 1-SPW MS: {old_ms_corrected_1spw}")
        remove_ms_safely(old_ms_corrected_1spw)

    print(f"[{datetime.now().isoformat()}] Combining multi-SPW MS back to 1 SPW: {old_ms_corrected_1spw}")
    cvel(
        vis=old_ms_multispw,
        outputvis=old_ms_corrected_1spw,
        mode="channel_b",
        nchan=-1,
        start=0,
        width=1,
    )

    print(f"[{datetime.now().isoformat()}] Overwriting FEED and SOURCE tables from {old_ms} to {old_ms_corrected_1spw} to prevent corruption")
    for ms_table in ("FEED", "SOURCE"):
        src_table = os.path.join(old_ms, ms_table)
        dest_table = os.path.join(old_ms_corrected_1spw, ms_table)
        if os.path.exists(src_table):
            if os.path.isdir(dest_table):
                shutil.rmtree(dest_table)
            tb_orig = table()
            tb_orig.open(src_table)
            tb_orig.copy(newtablename=dest_table)
            tb_orig.close()

    # Split corrected data to new_ms
    if os.path.exists(new_ms):
        print(f"[{datetime.now().isoformat()}] Removing existing output MS: {new_ms}")
        remove_ms_safely(new_ms)

    print(f"[{datetime.now().isoformat()}] split (corrected 1spw to new_ms): vis={old_ms_corrected_1spw}, outputvis={new_ms}")
    split(vis=old_ms_corrected_1spw, outputvis=new_ms, datacolumn="corrected")

    # Clean up temporary MSes
    remove_ms_safely(old_ms_multispw, ignore_errors=True)
    remove_ms_safely(old_ms_corrected_1spw, ignore_errors=True)

def check_caltable_quality(
    caltable: str, 
    report_path: str, 
    max_flagged_antenna_fraction: float = 0.5, 
    max_bad_timestep_fraction: float = 0.5
) -> bool:
    """
    Check if a calibration table has too many flagged solutions.
    Returns True if quality is OK (passed), False if quality is poor (failed).
    Also writes a detailed QC log report to report_path.
    """
    import numpy as np
    from casatools import table
    
    print(f"[{datetime.now().isoformat()}] Running selfcal quality check on {caltable}")
    
    tb = table()
    try:
        tb.open(caltable)
        flags = tb.getcol("FLAG")  # Shape: (num_pols, num_chans, num_rows)
        times = tb.getcol("TIME")
        antennas = tb.getcol("ANTENNA1")
        spws = tb.getcol("SPECTRAL_WINDOW_ID")
    except Exception as e:
        print(f"Error opening or reading caltable {caltable}: {e}")
        # If we cannot read it, assume failure
        return False
    finally:
        tb.close()
        
    # Collapse flag across valid pols and chans (if any are flagged, row is considered flagged)
    # Ignore polarizations that are 100% flagged across the entire table (e.g. uncalibrated pols)
    num_pols, num_chans, num_rows = flags.shape
    pol_fully_flagged = np.all(flags, axis=(1, 2))  # Shape: (num_pols,)
    valid_pols = np.where(~pol_fully_flagged)[0]
    if len(valid_pols) == 0:
        row_flagged = np.ones(num_rows, dtype=bool)
    else:
        row_flagged = np.any(flags[valid_pols, :, :], axis=(0, 1))
    
    unique_spws = np.unique(spws)
    failed_spws = []
    report_lines = []
    report_lines.append(f"Quality Control Report for Caltable: {caltable}")
    report_lines.append(f"Timestamp: {datetime.now().isoformat()}")
    report_lines.append("-" * 60)
    
    overall_failed = False
    for spw in unique_spws:
        spw_mask = (spws == spw)
        spw_times = times[spw_mask]
        spw_antennas = antennas[spw_mask]
        spw_flags = row_flagged[spw_mask]
        
        unique_times = np.unique(spw_times)
        num_timesteps = len(unique_times)
        if num_timesteps == 0:
            report_lines.append(f"SPW {spw}: No timesteps found.")
            continue
            
        bad_timesteps_count = 0
        for t in unique_times:
            t_mask = (spw_times == t)
            t_flags = spw_flags[t_mask]
            total_ant = len(t_flags)
            if total_ant == 0:
                continue
            flagged_ant = np.sum(t_flags)
            flagged_fraction = flagged_ant / total_ant
            if flagged_fraction > max_flagged_antenna_fraction:
                bad_timesteps_count += 1
                
        bad_timestep_fraction = bad_timesteps_count / num_timesteps
        is_spw_bad = (bad_timestep_fraction > max_bad_timestep_fraction)
        
        report_lines.append(f"SPW {spw}:")
        report_lines.append(f"  Total timesteps: {num_timesteps}")
        report_lines.append(f"  Timesteps with >{max_flagged_antenna_fraction*100:.0f}% flagged antennas: {bad_timesteps_count} ({bad_timestep_fraction*100:.2f}%)")
        report_lines.append(f"  Status: {'FAILED' if is_spw_bad else 'PASSED'}")
        
        if is_spw_bad:
            overall_failed = True
            failed_spws.append(int(spw))
            
    report_lines.append("-" * 60)
    report_lines.append(f"Overall Selfcal Quality Status: {'FAILED' if overall_failed else 'PASSED'}")
    if overall_failed:
        report_lines.append(f"Failed SPWs: {failed_spws}")
        
    report_content = "\n".join(report_lines)
    
    # Write report to disk
    try:
        os.makedirs(os.path.dirname(os.path.abspath(report_path)), exist_ok=True)
        with open(report_path, "w") as f:
            f.write(report_content)
        print(f"[{datetime.now().isoformat()}] QC Report written to {report_path}")
    except Exception as e:
        print(f"Warning: Failed to write QC report to {report_path}: {e}")
        
    # Also print to stdout
    print(report_content)
    
    return not overall_failed