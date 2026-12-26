#!/usr/bin/env python3
"""
extract_ds_orchestrator.py

Launch dstools-extract-ds over all (source, scan, beam) combinations
from an observation-level super-summary votable catalogue outta fastducc aggregate_obs.

Requires the dstools package (radio-dstools) on all workers.  The extraction logic mirrors
extract_ds.py's CLI entrypoint.

Two beam-selection modes are supported:
  - union (default): use the union beam list in the obs-level catalogue (column 'beams_all').
  - strict: optionally refine per-scan beam sets by reading each per-scan super-summary VOT
            and matching sky position (within --match-arcsec) to choose only beams listed
            for that source in that scan. (Requires astropy.)

Schedulers:
  - local: LocalCluster (process-based by default)
  - slurm: SLURMCluster (requires dask_jobqueue)
  - existing: connect to an existing scheduler via --scheduler-address

Example:
  python extract_ds_orchestrator.py \
    --sbid SB77974 \
    --data-root /fred/oz451/$USER/data \
    --catalogue /fred/oz451/$USER/data/SB77974/candidates/LTR_1733-2344.SB77974_obs_boxcar_super_summary.vot \
    --out-subdir extract_ds \
    --scheduler slurm --n-workers 48 --cores 1 --mem 4GB --walltime 00:30:00 \
    --job-prologue "module load python-scientific/3.11.5-foss-2023b; source /fred/oz451/azic/scripts/crystalball_nt/bin/activate" \
    --ms-glob-template "**/*%s*.ms" --overwrite
"""
from __future__ import annotations
import argparse
import math
import os
import sys
import glob
import time
import re
import shutil
from dataclasses import dataclass
from pathlib import Path
from typing import List, Dict, Tuple, Optional, Set

# ---- dstools imports (lazy loaded in extract_single_ms) ------
import warnings
import h5py
import numpy as np
from astropy.wcs import FITSFixedWarning
warnings.filterwarnings("ignore", category=FITSFixedWarning, append=True)

# ---- Dask -------------------------------------------------------------------
from dask.distributed import Client, as_completed
try:
    from dask.distributed import LocalCluster
except Exception:
    LocalCluster = None
try:
    from dask_jobqueue import SLURMCluster
except Exception:
    SLURMCluster = None

# Optional Astropy for strict beam mapping

from astropy.table import Table
import astropy.units as u
from astropy.coordinates import SkyCoord

@dataclass
class ExtractTask:
    source_id: str
    srcname: str
    ra_deg: float
    dec_deg: float
    scan_id: str
    beam_id: str
    ms_path: Path
    out_file: Path
    dm: float = 0.0
    snr: float = np.nan
    field: str = ""
    sbid: str = ""
    max_snr_time_center: Optional[float] = None
    max_snr_width: Optional[int] = None
    max_snr_scan_id: str = ""
    max_snr_beam: str = ""
    method: str = ""

def _normalise_datacolumn(value: str) -> str:
    """Normalise datacolumn CLI value to canonical lowercase key ('data', 'corrected', 'model')."""
    v = str(value).strip().lower()
    mapping = {
        'data': 'data',
        'corrected': 'corrected',
        'corrected_data': 'corrected',
        'model': 'model',
        'model_data': 'model',
    }
    if v not in mapping:
        raise argparse.ArgumentTypeError(
            f"Invalid datacolumn '{value}'. Choose from data, corrected, model (or DATA, CORRECTED_DATA, MODEL_DATA)."
        )
    return mapping[v]


# ---------------- CLI args ---------------------------------------------------
def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Orchestrate phased dynamic spectrum extraction (fastducc in-memory streaming or legacy dstools) over (source, scan, beam) combos.",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    # Inputs
    p.add_argument('--sbid', required=True, help='SBID, e.g. SB77974')
    p.add_argument('--data-root', required=True, help='Root directory holding SBIDs')
    p.add_argument('--catalogue', default='', help='Obs-level super-summary VOTable; if empty, auto-discover by KIND')
    p.add_argument('--kind', choices=['boxcar', 'variance', 'uv_ffa', 'nufft'], default='boxcar', help='Used only for auto-discovery if --catalogue not provided')
    p.add_argument('--sbid-subdir', default=None, help='subdir under root directory containing candidates. Might be useful if have done fastducc on concatenated scan under <sbid>/native_combined/')

    # Dataset Mode
    p.add_argument('--mode', choices=['combined', 'per-scan'], default='combined',
                   help="Extraction mode: 'combined' expects a single concatenated dataset, 'per-scan' processes individual scans.")
    p.add_argument('--combined-dir', default='native_combined', help="Subdirectory name for combined mode dataset (e.g. 'native_combined').")

    # Beam mapping mode
    p.add_argument('--beam-scope', choices=['union','strict'], default='union',
                   help="Use obs-level union beams (union) or derive per-scan beams by matching per-scan super-summary VOTs (strict)")
    
    p.add_argument('--scan-scope', choices=['catalogue','all'], default='catalogue',
                   help="Which scans to consider per candidate (per-scan mode): those listed in the catalogue ('catalogue') or all scans found on disk ('all').")
    p.add_argument('--match-arcsec', type=float, default=35.0, help='Sky match radius when --beam-scope=strict')

    # File discovery & outputs
    p.add_argument('--ms-glob-template', default='**/cracoData*%s*uvsub.ms', help='Glob relative to <SBID>/<scan> to find MS for beam (%s -> beam id)')
    p.add_argument('--overwrite', action='store_true', help='Overwrite existing .ds outputs')
    p.add_argument('--dry-run', action='store_true', help='Only print actions without running')

    # Filtering
    p.add_argument('--min-snr', type=float, default=None, help='Optional min S/N threshold (filter rows)')
    p.add_argument('--min-dm', type=float, default=None, help='Optional min DM threshold (pc cm^-3)')
    p.add_argument('--min-wobs-ms', '--min-width-ms', type=float, default=None, help='Optional min pulse width Wobs (ms)')
    p.add_argument('--max-cands', type=int, default=None, help='Maximum number of top candidates to process')
    p.add_argument('--scratch-dir', default=None, help='Scratch directory for temporary MS symlinks and dstools processing')
    p.add_argument('--source-id', type=str, default='', help='Only run for this source_id (useful for debugging)')

    # Engine & Performance Tuning
    p.add_argument('--engine', choices=['fastducc', 'dstools'], default='fastducc',
                   help="Dynamic spectrum extraction engine: 'fastducc' (in-memory streaming visibility engine) or 'dstools' (legacy CASA).")
    p.add_argument('--max-cands-per-pass', type=int, default=10,
                   help="Maximum candidates batched per MS in a single streaming pass (fastducc engine).")
    p.add_argument('--chunk-rows', type=int, default=100000,
                   help="Number of rows per MS streaming chunk (fastducc engine).")
    p.add_argument('--pol', default='I',
                   help="Polarization to extract ('I', 'XX', 'YY', etc.) (fastducc engine).")
    p.add_argument('--update-summary-plots', action='store_true', default=True,
                   help="Update candidate summary diagnostic plots to incorporate dynamic spectrum waterfall and lightcurve.")
    p.add_argument('--no-update-summary-plots', action='store_false', dest='update_summary_plots',
                   help="Disable updating candidate summary diagnostic plots.")

    # Extraction options
    p.add_argument('--datacolumn', type=_normalise_datacolumn, default='data',
                   help="MS data column: data/DATA, corrected/CORRECTED_DATA, or model/MODEL_DATA")
    p.add_argument('--primary-beam', default='', help='Path to PB image; provide non-existent path to compute separately (requires phasecentre)')
    p.add_argument('--noflag', action='store_true', help='Remove flagging mask')
    p.add_argument('--baseline-average', dest='baseline_average', action='store_true', default=True, help='Average over baseline axis')
    p.add_argument('--no-baseline-average', dest='baseline_average', action='store_false', help='Disable averaging over baseline axis')
    p.add_argument('--minuvdist', type=float, default=0.0, help='Minimum UV distance in metres if averaging over baselines')
    p.add_argument('--verbose', action='store_true', help='Verbose extraction logging')

    # Dask scheduler choices
    p.add_argument('--scheduler', choices=['local','slurm','existing'], default='local')
    p.add_argument('--scheduler-address', default='', help='Connect to an existing scheduler (when --scheduler=existing)')

    # Dask common sizing
    p.add_argument('--n-workers', type=int, default=8, help='Number of workers (local or slurm)')
    p.add_argument('--cores', type=int, default=1, help='Cores per worker')
    p.add_argument('--threads-per-worker', type=int, default=None, help='Threads per worker (local only; default=cores)')
    p.add_argument('--mem', default='4GB', help='Memory per worker (slurm: e.g. 4GB; local: ignored)')
    p.add_argument('--walltime', default='01:00:00', help='Walltime per worker (slurm only)')

    # SLURM specifics
    p.add_argument('--queue', default='', help='SLURM partition/queue name (slurm only)')
    p.add_argument('--project', default='', help='SLURM account/project (slurm only)')
    p.add_argument('--job-extra', default='', help='Extra #SBATCH lines (semicolon-separated)')
    p.add_argument('--job-prologue', default='module load python-scientific/3.11.5-foss-2023b ; unset PYTHONPATH; source /fred/oz451/azic/scripts/crystalball_nt/bin/activate', help='Commands to run in SLURM job before worker starts (semicolon-separated)')
    p.add_argument('--python', default='', help='Python executable wrapper (slurm only, e.g. apptainer exec ... python)')

    # Execution tuning
    p.add_argument('--batch-size', type=int, default=200, help='Submit tasks in batches to limit scheduler pressure')
    p.add_argument('--retries', type=int, default=1, help='Number of retries per task on failure')
    p.add_argument('--sleep-between-batches', type=float, default=0.0, help='Seconds to sleep between batches')

    if argv is None:
        argv = sys.argv[1:]
    merged_argv = []
    i = 0
    while i < len(argv):
        if argv[i] == '--job-extra' and i + 1 < len(argv) and not argv[i+1].startswith('--job-'):
            merged_argv.append(f"--job-extra={argv[i+1]}")
            i += 2
        else:
            merged_argv.append(argv[i])
            i += 1

    return p.parse_args(merged_argv)

# ---------------- Helpers ----------------------------------------------------

def wrap_ra_0_360(ra_deg: float) -> float:
    if not math.isfinite(ra_deg):
        return ra_deg
    return ra_deg % 360.0


def split_list(s: str) -> List[str]:
    if not s:
        return []
    return re.findall(r'[^\s,]+', s.strip('"'))

def load_obs_catalogue(
    vot_path: Path,
    min_snr: Optional[float] = None,
    only_source_id: str = '',
    min_dm: Optional[float] = None,
    min_wobs_ms: Optional[float] = None,
    max_cands: Optional[int] = None,
) -> List[Dict[str, str]]:
    """Load obs-level super-summary from VOTable and return normalised rows.
    Expected columns (best-effort):
      source_id/srcname, ra_deg, dec_deg, max_snr/snr,
        scan_ids or scan_ids_all (defaults to ['combined'] if absent),
        beams_all, max_snr_beam, and optional period/duty-cycle/DM columns.
    """
    t = Table.read(vot_path, format='votable')
    rows: List[Dict[str, str | List[str]]] = []
    # Column fallbacks
    def get_col(*names):
        return next((n for n in names if n in t.colnames), None)

    col_sid = get_col('source_id', 'srcname', 'source_name', 'name')
    col_name = get_col('srcname', 'source_name', 'name')
    col_ra = get_col('ra_deg')
    col_dec = get_col('dec_deg')
    col_snr = get_col('max_snr', 'snr')
    col_scans = get_col('scan_ids', 'scan_ids_all', 'scans_all')
    col_beams = get_col('beams_all', 'beam', 'max_snr_beam')
    col_max_beam = get_col('max_snr_beam', 'beam')
    col_max_scan = get_col('max_snr_scan_id')
    col_max_time = get_col('max_snr_time_center')
    col_max_width = get_col('max_snr_width')
    col_dm = get_col('best_dm', 'dm', 'dm_all')
    col_p = get_col('period_s', 'period', 'p0', 'p')
    col_dc = get_col('best_duty_cycle', 'duty_cycle')
    col_method = get_col('method')

    if not (col_sid and col_ra and col_dec):
        raise ValueError('VOTable missing required columns (need at least source_id/srcname, ra_deg, dec_deg)')

    for r in t:
        try:
            sid = str(r[col_sid])
            if only_source_id and sid != only_source_id:
                continue
            name = str(r[col_name]) if col_name else f'SRC_{sid}'
            ra = float(r[col_ra])
            dec = float(r[col_dec])
            ra = wrap_ra_0_360(ra)
            scans = str(r[col_scans]) if col_scans else ''
            beams = str(r[col_beams]) if col_beams else ''
            snr_val = float(r[col_snr]) if col_snr else float('nan')
            if (min_snr is not None) and (not math.isnan(snr_val)) and (snr_val < min_snr):
                continue

            dm_str = str(r[col_dm]) if col_dm else '0.0'
            try:
                dm_val = float(dm_str.split(',')[0])
            except (ValueError, IndexError):
                dm_val = 0.0
            if (min_dm is not None) and (dm_val < min_dm):
                continue

            p_val = float(r[col_p]) if col_p else 0.0
            dc_val = float(r[col_dc]) if col_dc else 0.0
            wobs_ms = p_val * dc_val * 1000.0 if (p_val > 0 and dc_val > 0) else 0.0
            if (min_wobs_ms is not None) and (wobs_ms < min_wobs_ms):
                continue

            scan_ids = split_list(scans)
            beams_all = split_list(beams)
            max_beam = (str(r[col_max_beam]).strip() if col_max_beam else '')
            max_beam = max_beam.split(',')[0].split()[0] if max_beam else ''
            max_scan = (str(r[col_max_scan]).strip() if col_max_scan else '')
            max_scan = max_scan.split(',')[0].split()[0] if max_scan else ''
            max_time = None
            if col_max_time:
                try:
                    max_time = float(r[col_max_time])
                except (ValueError, TypeError):
                    max_time = None
            max_width = None
            if col_max_width:
                try:
                    max_width = int(r[col_max_width])
                except (ValueError, TypeError):
                    max_width = None
            cand_method = str(r[col_method]).strip() if col_method else ''
            if not scan_ids:
                scan_ids = ['combined']
            rows.append({
                'source_id': sid,
                'srcname': name,
                'ra_deg': f"{ra:.9f}",
                'dec_deg': f"{dec:.9f}",
                'max_snr': snr_val,
                'snr': snr_val,
                'scan_ids': scan_ids,
                'beams_all': beams_all,
                'max_snr_beam': max_beam,
                'max_snr_scan_id': max_scan,
                'max_snr_time_center': max_time,
                'max_snr_width': max_width,
                'method': cand_method,
                'dm': dm_str,
            })
        except Exception as e:
            print(f"[WARN] Skipping VOT row due to parse error: {e}")

    if max_cands is not None:
        rows.sort(
            key=lambda x: (
                float(x['max_snr']) if (x.get('max_snr') is not None and not math.isnan(float(x['max_snr']))) else -999.0
            ),
            reverse=True,
        )
        if len(rows) > max_cands:
            rows = rows[:max_cands]
    return rows


def discover_catalogue(sbid_dir: Path, sbid: str, kind: str, sbid_subdir: str | None = None) -> Path:
    if sbid_subdir is None:
        cand_dir = sbid_dir / 'candidates'
    else:
        cand_dir = sbid_dir / f'{sbid_subdir}/candidates'
    for ext in ['vot', 'xml']:
        if pats := list(cand_dir.glob(f"*.{sbid}_obs_{kind}_super_summary.{ext}")):
            return pats[0]
        if pats := list(cand_dir.glob(f"*.{sbid}_field_{kind}_super_summary.{ext}")):
            return pats[0]
        elif pats := list(cand_dir.glob(f"*.{sbid}_field_{kind}_super_summary.{ext}")):
            return pats[0]
    raise FileNotFoundError(f"No VOTable found under {cand_dir} for kind={kind}")

def discover_all_scans(sbid_dir: Path) -> list[str]:
    """
    Discover scan IDs under <SBID>.
    Matches immediate subdirectories whose names are exactly 14 digits,
    e.g. /.../SB77974/20251015072402
    """
    scans = [p.name for p in sbid_dir.iterdir() if p.is_dir() and re.match(r'^\d{14}$', p.name)]
    return sorted(scans)


def find_ms_for_scan_beam(scan_dir: Path, beam_id: str, ms_glob_template: str) -> List[Path]:
    pat = ms_glob_template % beam_id
    results = list(scan_dir.glob(pat))
    if not results:
        # Fallback: strip leading directory wildcards (like */ or **/) if we are in combined mode
        # or MS is directly in scan_dir.
        stripped = re.sub(r'^[*/]+', '', pat)
        if stripped != pat:
            results = list(scan_dir.glob(stripped))
    return results


def per_scan_beams_strict(sbid_dir: Path, scan_id: str, ra_deg: float, dec_deg: float,
                          kind: str, match_arcsec: float) -> Set[str]:
    cand_dir = sbid_dir / scan_id / 'candidates'
    vot_files = list(cand_dir.glob(f"*.*_{scan_id}_{kind}_super_summary.vot"))
    if not vot_files:
        vot_files = list(cand_dir.glob(f"*.*_{scan_id}_{kind}_super_summary.xml"))
    if not vot_files:
        return set()
    try:
        t = Table.read(vot_files[0], format='votable')
    except Exception:
        return set()
    if ('ra_deg' not in t.colnames) or ('dec_deg' not in t.colnames):
        return set()
    try:
        coords_tab = SkyCoord(ra=[float(x) for x in t['ra_deg']] * u.deg,
                              dec=[float(x) for x in t['dec_deg']] * u.deg,
                              frame='icrs')
        target = SkyCoord(ra=ra_deg * u.deg, dec=dec_deg * u.deg, frame='icrs')
        idx, sep2d, _ = target.match_to_catalog_sky(coords_tab)
        if sep2d.arcsec <= match_arcsec:
            beams = t[idx]['beams_all'] if 'beams_all' in t.colnames else ''
            return set(split_list(str(beams)))
    except Exception:
        return set()
    return set()

# --- naming helpers ---

def parse_field_from_catalogue_path(cat_path: Path) -> str:
    base = cat_path.name
    m = re.match(r'^(?P<field>[^.]+)\.SB\d{5,}_obs_(?:boxcar|variance)_super_summary\.(?:vot|xml)$', base, re.IGNORECASE)
    return m.group('field') if m else ''



def safe_name(s: str) -> str:
    """Sanitise a srcname for filenames (allow [A-Za-z0-9._+-], replace others with '_')."""
    t = re.sub(r'[^A-Za-z0-9._+-]+', '_', s.strip())
    t = re.sub(r'_+', '_', t).strip('_')
    return t or 'SRC'

# ---------------- dstools API worker ----------------------------------------

def extract_single_ms(ms_path: Path, out_file: Path, *,
                          datacolumn: str='data',
                          phasecentre: Optional[Tuple[float,float]]=None,
                          primary_beam: Optional[str]=None,
                          noflag: bool=False,
                          baseline_average: bool=True,
                          minuvdist: float=0.0,
                          verbose: bool=False) -> None:
    """Pythonic equivalent of extract_ds.py main() for a single MS.
    - ms_path: path to .ms
    - out_file: path to output .ds (HDF5)
    - phasecentre: (ra_deg, dec_deg) or None
    """
    from importlib.metadata import version
    from dstools.logger import setupLogger
    from dstools.ms import MeasurementSet, combine_spws, extract_baselines
    from dstools.imaging import get_pb_correction
    from dstools.utils import parse_coordinates

    setupLogger(verbose=verbose)
    columns = {
        'data': 'DATA',
        'corrected': 'CORRECTED_DATA',
        'model': 'MODEL_DATA',
    }
    if datacolumn not in columns:
        raise ValueError(f"Unsupported datacolumn: {datacolumn}")
    datacolumn_name = columns[datacolumn]

    ms = MeasurementSet(ms_path)
    if not ms.column_exists(datacolumn_name):
        raise RuntimeError(f"{ms} does not contain {datacolumn_name} column")

    # Combine SPWs only if more than 1 spectral window exists
    if ms.nspws > 1:
        ms = combine_spws(ms)

    # Optionally rotate phasecentre
    pos = None
    if phasecentre is not None:
        ra_deg, dec_deg = phasecentre
        pos = parse_coordinates((str(ra_deg), str(dec_deg)))
        ms = ms.rotate_phasecentre(pos)

    # Primary beam correction scale
    if (primary_beam is not None) and (phasecentre is not None):
        pb_scale = get_pb_correction(ms, pos, Path(primary_beam))
    else:
        pb_scale = 1

    # Header with obs properties
    header = ms.header(datacolumn=datacolumn_name, pb_scale=pb_scale)

    # Baseline average if requested
    if baseline_average:
        ms = ms.average_baselines(minuvdist)

    # Output arrays
    visibilities = np.full(ms.dimensions, np.nan, dtype=complex)
    flags = np.full(ms.dimensions, np.nan, dtype=bool)
    uvdist = np.full(ms.nbaselines, np.nan)

    # Build cubes per baseline
    results = extract_baselines(ms, datacolumn_name)
    for baseline in results:
        baseline_idx, data_idx = baseline['baseline'], baseline['data_idx']
        visibilities[baseline_idx, data_idx] = baseline['data']
        flags[baseline_idx, data_idx] = baseline['flags']
        uvdist[baseline_idx] = baseline['uvdist']

    # Apply flags
    if not noflag:
        visibilities[flags] = np.nan

    # Apply PB correction
    visibilities /= header['pb_scale']

    out_file.parent.mkdir(parents=True, exist_ok=True)
    with h5py.File(out_file, 'w', track_order=True) as f:
        f.attrs['dstools_version'] = version('radio-dstools')
        for attr in header:
            f.attrs[attr] = header[attr]
        f.create_dataset('time', data=ms.times)
        f.create_dataset('frequency', data=ms.channels)
        f.create_dataset('uvdist', data=uvdist)
        f.create_dataset('flux', data=visibilities)

    # Clean up temporary MS directories scoped to this MS to avoid racing concurrent workers
    for tmp_ms in ms_path.parent.glob(f"{ms_path.stem}*dstools-temp*.*ms"):
        shutil.rmtree(tmp_ms, ignore_errors=True)

# ---------------- Task builder ----------------------------------------------

def build_tasks(
    rows: List[Dict[str,str]],
    sbid_dir: Path,
    ms_glob_template: str,
    beam_scope: str,
    kind: str,
    match_arcsec: float,
    *,
    fieldname: str,
    sbid: str,
    scan_scope: str,
    mode: str,
    combined_dir: str,
) -> List[ExtractTask]:
    tasks: List[ExtractTask] = []

    all_scans = discover_all_scans(sbid_dir) if scan_scope == 'all' else None
    for row in rows:
        sid = row['source_id']
        name_raw = row['srcname']
        name = safe_name(name_raw)
        ra = float(row['ra_deg']); dec = float(row['dec_deg'])
        union_beams = row['beams_all']
        max_beam = str(row.get('max_snr_beam', '') or '').strip()
        try:
            cand_dm = float(str(row.get('dm', 0.0)).split(',')[0])
        except Exception:
            cand_dm = 0.0

        snr_raw = row.get('max_snr', row.get('snr', np.nan))
        try:
            cand_snr = float(str(snr_raw).split(',')[0])
        except Exception:
            cand_snr = np.nan

        max_time_cand = row.get('max_snr_time_center')
        max_width_cand = row.get('max_snr_width')
        max_scan_cand = str(row.get('max_snr_scan_id', '') or '').strip()
        method_cand = str(row.get('method', '') or '').strip()

        if mode == 'combined':
            scan_dir = sbid_dir / combined_dir
            if not scan_dir.is_dir():
                print(f"[WARN] Missing combined scan dir: {scan_dir}")
                continue
            beams = {max_beam} if max_beam else set(union_beams)
            for b in sorted(beams):
                ms_list = find_ms_for_scan_beam(scan_dir, b, ms_glob_template)
                if not ms_list:
                    print(f"[INFO] No MS for combined dir beam={b}; skipping")
                    continue
                cand_dir = scan_dir / 'candidates'
                cand_dir.mkdir(parents=True, exist_ok=True)
                out_name = f"{fieldname}.{sbid}.{b}.combined_cand_{name}.ds"
                out_file = cand_dir / out_name
                for ms in ms_list:
                    tasks.append(ExtractTask(
                        sid, name, ra, dec, 'combined', b, ms, out_file,
                        dm=cand_dm, snr=cand_snr, field=fieldname, sbid=sbid,
                        max_snr_time_center=max_time_cand,
                        max_snr_width=max_width_cand,
                        max_snr_scan_id=max_scan_cand,
                        max_snr_beam=max_beam,
                        method=method_cand,
                    ))
        else:
            scan_ids = all_scans if (all_scans is not None) else row['scan_ids'] #choose according to scope
            for sc in scan_ids:
                scan_dir = sbid_dir / sc
                if not scan_dir.is_dir():
                    print(f"[WARN] Missing scan dir: {scan_dir}")
                    continue
                # Always prefer the max S/N beam if present 
                if max_beam:
                    beams = {max_beam}
                else:
                    # legacy fallback (older catalogues)
                    if beam_scope == 'strict':
                        beams = per_scan_beams_strict(sbid_dir, sc, ra, dec, kind, match_arcsec) or set(union_beams)
                    else:
                        beams = set(union_beams)

                for b in sorted(beams):
                    ms_list = find_ms_for_scan_beam(scan_dir, b, ms_glob_template)
                    if not ms_list:
                        print(f"[INFO] No MS for scan={sc} beam={b}; skipping")
                        continue
                    # Output as <SBID>/<scan>/candidates/<fieldname>.<SBID>.beam<beam>.<scan>_cand_<srcname>.ds
                    cand_dir = scan_dir / 'candidates'
                    cand_dir.mkdir(parents=True, exist_ok=True)
                    out_name = f"{fieldname}.{sbid}.{b}.{sc}_cand_{name}.ds"
                    out_file = cand_dir / out_name
                    for ms in ms_list:
                        tasks.append(ExtractTask(
                            sid, name, ra, dec, sc, b, ms, out_file,
                            dm=cand_dm, snr=cand_snr, field=fieldname, sbid=sbid,
                            max_snr_time_center=max_time_cand,
                            max_snr_width=max_width_cand,
                            max_snr_scan_id=max_scan_cand,
                            max_snr_beam=max_beam,
                            method=method_cand,
                        ))
    return tasks

# ---------------- Dynamic Spectrum & Plot Updating Helpers -------------------

def _maybe_update_candidate_summary_plot(task: ExtractTask, ds_file: Path, max_plots: int = 10) -> bool:
    """
    Search for existing candidate diagnostic summary plot(s) (*cand_<srcname>*_summary.pdf)
    and update them in-place with the newly extracted dynamic spectrum waterfall and lightcurve.
    """
    try:
        from fastducc.candidate_tools.plotting import update_candidate_summary_with_dynspec
    except ImportError:
        return False

    search_dirs = [
        task.out_file.parent,
        task.out_file.parent / "plots",
        task.out_file.parent.parent / "candidates",
        task.out_file.parent.parent / "plots",
    ]

    # Search upwards for the SBID directory, e.g. /path/to/<SBID>/...
    sbid_dir = None
    for p in task.out_file.parents:
        if re.match(r"^SB\d+$", p.name):
            sbid_dir = p
            break

    if sbid_dir is not None:
        for kind in ("boxcar", "variance"):
            cand_plot_dir = sbid_dir / "candidates" / kind / task.srcname / "plots"
            if cand_plot_dir.is_dir():
                search_dirs.append(cand_plot_dir)

    found_plots = []
    seen = set()
    for sdir in search_dirs:
        if not sdir.is_dir():
            continue
        matches = (
            list(sdir.glob(f"*{task.srcname}*_summary.pdf"))
            + list(sdir.glob(f"*cand_{task.srcname}*_summary.pdf"))
        )
        for p in matches:
            resolved = p.resolve()
            if resolved not in seen and resolved.is_file():
                seen.add(resolved)
                found_plots.append(resolved)

    # If no existing summary plot was found on disk (e.g. --defer-summary-plots was used during search),
    # discover candidate cutouts/fullframes to generate the single-pass summary plot directly.
    if not found_plots:
        for sdir in search_dirs:
            if not sdir.is_dir():
                continue
            for cd in [sdir, sdir / "cutouts", sdir.parent / "cutouts"]:
                if not cd.is_dir():
                    continue
                cut_matches = (
                    list(cd.glob(f"*{task.srcname}*cutout.fits"))
                    + list(cd.glob(f"*cand_{task.srcname}*cutout.fits"))
                )
                for c_file in cut_matches:
                    if c_file.is_file():
                        # Synthesize target summary PDF path in the candidate's canonical plots directory
                        base_cand_dir = c_file.parent.parent if c_file.parent.name == "cutouts" else c_file.parent
                        target_plot_dir = base_cand_dir / "plots"
                        target_plot_dir.mkdir(parents=True, exist_ok=True)
                        target_name = c_file.name.replace("_cutout.fits", "_summary.pdf")
                        synth_plot = target_plot_dir / target_name
                        if synth_plot not in seen:
                            seen.add(synth_plot)
                            found_plots.append(synth_plot)

    # Sort plots: prioritize matching the best aggregated candidate detection parameters
    # (time_center/MJD, width, scan, beam, method)
    target_mjd = None
    if getattr(task, "max_snr_time_center", None) is not None:
        try:
            target_mjd = float(task.max_snr_time_center) / 86400.0
        except Exception:
            target_mjd = None
    target_width = getattr(task, "max_snr_width", None)
    target_scan = getattr(task, "max_snr_scan_id", "") or (task.scan_id if task.scan_id != 'combined' else "")
    target_beam = getattr(task, "max_snr_beam", "") or task.beam_id or ""
    clean_beam = f"beam{target_beam.replace('beam', '')}" if target_beam else ""
    target_method = getattr(task, "method", "")

    def sort_key(p: Path):
        name = p.name
        score = 0.0

        # 1. Detection time / MJD match (highest weight)
        if target_mjd is not None:
            mjd_m = re.search(r'MJD([\d.]+)', name)
            if mjd_m:
                try:
                    file_mjd = float(mjd_m.group(1))
                    delta_sec = abs(file_mjd - target_mjd) * 86400.0
                    if delta_sec < 1.0:
                        score += 1000.0
                    elif delta_sec < 60.0:
                        score += max(0.0, 500.0 - delta_sec * 5.0)
                except Exception:
                    pass

        # 2. Width match (boxcar W)
        w_m = re.search(r'_w(\d+)', name)
        if w_m and target_width is not None:
            try:
                file_w = int(w_m.group(1))
                if file_w == int(target_width):
                    score += 200.0
                else:
                    # Partial credit for closer widths
                    score += max(0.0, 50.0 - abs(file_w - int(target_width)))
            except Exception:
                pass
        elif w_m:
            score += min(int(w_m.group(1)), 10)

        # 3. Scan ID match
        if target_scan and target_scan != 'combined' and target_scan in name:
            score += 100.0
        elif task.scan_id and task.scan_id != 'combined' and task.scan_id in name:
            score += 50.0

        # 4. Beam match
        if clean_beam and clean_beam in name:
            score += 80.0

        # 5. Method match (boxcar vs variance)
        if target_method:
            if target_method in name:
                score += 50.0

        return -score

    found_plots.sort(key=sort_key)

    updated_any = False
    count = 0
    ds_mtime = ds_file.stat().st_mtime if ds_file.exists() else 0
    cand_info = {
        "srcname": task.srcname,
        "snr": getattr(task, "snr", np.nan),
        "dm": getattr(task, "dm", 0.0),
        "sbid": getattr(task, "sbid", ""),
        "beam": getattr(task, "beam_id", ""),
        "scan": getattr(task, "scan_id", ""),
        "field": getattr(task, "field", ""),
        "ra_deg": getattr(task, "ra_deg", None),
        "dec_deg": getattr(task, "dec_deg", None),
        "width": getattr(task, "max_snr_width", None),
        "method": getattr(task, "method", ""),
    }
    for p in found_plots:
        png_p = p.with_suffix(".png")
        # If PNG already exists and was modified after the .ds file, skip re-rendering
        if png_p.is_file() and png_p.stat().st_mtime >= ds_mtime:
            continue
        try:
            update_candidate_summary_with_dynspec(p, ds_file, candidate_info=cand_info)
            updated_any = True
            count += 1
            if max_plots > 0 and count >= max_plots:
                break
        except Exception as e:
            print(f"[WARN] Failed to update summary plot {p} with {ds_file.name}: {e}", flush=True)

    return updated_any


def run_ms_batch_fastducc(
    ms_path: Path,
    tasks: List[ExtractTask],
    *,
    overwrite: bool = False,
    dry_run: bool = False,
    chunk_rows: int = 100000,
    pol: str = "I",
    datacolumn: str = "data",
    minuvdist: float = 0.0,
    update_summary_plots: bool = True,
) -> List[Tuple[str, str, int]]:
    """
    Extract dynamic spectra for multiple candidates sharing the same Measurement Set
    in a single in-memory streaming pass using fastducc.dynspec.
    """
    col_map = {
        "data": "DATA",
        "corrected": "CORRECTED_DATA",
        "model": "MODEL_DATA",
    }
    ms_datacolumn = col_map.get(datacolumn.lower(), datacolumn.upper())

    results: List[Tuple[str, str, int]] = []
    pending_tasks: List[ExtractTask] = []

    for t in tasks:
        if (not overwrite) and t.out_file.exists() and t.out_file.stat().st_size > 0:
            # Full observation .ds already on disk: passing as no-op for MS extraction.
            # Rather than extracting from MS, pull chunk ds out of presaved .ds on disk to update plot.
            plot_updated = False
            if update_summary_plots:
                try:
                    plot_updated = _maybe_update_candidate_summary_plot(t, t.out_file)
                except Exception as e:
                    print(f"[WARN] Plot update failed for {t.out_file.name}: {e}", flush=True)
            msg = "exists (no-op)" + (" (summary plot updated from presaved ds)" if plot_updated else "")
            results.append((str(t.out_file), msg, 0))
        else:
            pending_tasks.append(t)

    if not pending_tasks:
        return results

    if dry_run:
        for t in pending_tasks:
            results.append((str(t.out_file), f"dry-run: fastducc in-memory extract for {t.srcname} from {ms_path.name}", 0))
        return results

    try:
        from fastducc.dynspec import extract_phased_dynamic_spectra_from_ms, write_dynamic_spectrum_hdf5
    except ImportError as e:
        for t in pending_tasks:
            results.append((str(t.out_file), f"failed to import fastducc.dynspec: {e}", 1))
        return results

    # Deduplicate pending targets by srcname so we only stream-phase-rotate once per source
    unique_targets = {}
    for t in pending_tasks:
        if t.srcname not in unique_targets:
            unique_targets[t.srcname] = {
                "id": t.srcname,
                "ra_deg": t.ra_deg,
                "dec_deg": t.dec_deg,
            }
    targets = list(unique_targets.values())

    try:
        dynspecs = extract_phased_dynamic_spectra_from_ms(
            ms_path=ms_path,
            targets=targets,
            chunk_rows=chunk_rows,
            pol=pol,
            datacolumn=ms_datacolumn,
            min_uv_distance_m=minuvdist,
            verbose=False,
        )
    except Exception as e:
        for t in pending_tasks:
            results.append((str(t.out_file), f"extraction exception: {e}", 1))
        return results

    # Save full observation .ds to disk once per candidate file, then update summary plots
    saved_files = set()
    for t in pending_tasks:
        spec_data = dynspecs.get(t.srcname)
        if spec_data is None:
            results.append((str(t.out_file), "candidate missing from extraction output", 1))
            continue
        try:
            if t.out_file not in saved_files:
                spec_data["cand_id"] = t.srcname
                extra_attrs = {"dm": float(t.dm)} if t.dm else {}
                write_dynamic_spectrum_hdf5(
                    spec_data=spec_data,
                    out_path=t.out_file,
                    datacolumn=ms_datacolumn,
                    attrs=extra_attrs,
                )
                saved_files.add(t.out_file)

            plot_updated = False
            if update_summary_plots:
                try:
                    plot_updated = _maybe_update_candidate_summary_plot(t, t.out_file)
                except Exception as e:
                    print(f"[WARN] Plot update failed for {t.out_file.name}: {e}", flush=True)

            msg = "ok" + (" (summary plot updated from presaved ds)" if plot_updated else "")
            results.append((str(t.out_file), msg, 0))
        except Exception as e:
            results.append((str(t.out_file), f"write/plot exception: {e}", 1))

    return results


# ---------------- Dask submission -------------------------------------------

def run_task(task: ExtractTask, *, overwrite: bool, dry_run: bool,
             datacolumn: str, primary_beam: str, noflag: bool,
             baseline_average: bool, minuvdist: float, verbose: bool,
             update_summary_plots: bool = True,
             scratch_dir: Optional[str] = None) -> Tuple[str, str, int]:
    """Run one extraction task via the Python API."""
    if (not overwrite) and task.out_file.exists() and task.out_file.stat().st_size > 0:
        return (str(task.out_file), 'exists', 0)
    if dry_run:
        cmd = f"dstools-extract-ds -d {datacolumn} -p {task.ra_deg:.9f} {task.dec_deg:.9f} {task.ms_path} {task.out_file}"
        return (str(task.out_file), 'dry-run: ' + cmd, 0)
    import tempfile
    # Create a unique temporary directory to host a symlink of the Measurement Set,
    # preventing collisions when running combine_spws or rotate_phasecentre concurrently.
    temp_dir_root: Optional[Path] = None
    for candidate in (
        scratch_dir,
        os.environ.get("GLOBAL_SCRATCH_DIR"),
        os.environ.get("JOBFS"),
        os.environ.get("TMPDIR"),
    ):
        if candidate and Path(candidate).exists() and os.access(candidate, os.W_OK):
            temp_dir_root = Path(candidate)
            break
    if temp_dir_root is None:
        temp_dir_root = Path(tempfile.gettempdir())
    unique_temp_dir = temp_dir_root / f"_dstools_temp_ms_{task.source_id}_{task.scan_id}_{task.beam_id}_{os.getpid()}"
    unique_temp_dir.mkdir(parents=True, exist_ok=True)
    symlink_path = unique_temp_dir / task.ms_path.name
    
    # Try to remove symlink if it exists (from previous aborted runs)
    if symlink_path.exists() or symlink_path.is_symlink():
        try:
            symlink_path.unlink()
        except Exception:
            pass
            
    try:
        symlink_path.symlink_to(task.ms_path)
    except Exception as e:
        shutil.rmtree(unique_temp_dir, ignore_errors=True)
        return (str(task.out_file), f'failed to create symlink: {e}', 1)
        
    try:
        extract_single_ms(
            symlink_path, task.out_file,
            datacolumn=datacolumn,
            phasecentre=(task.ra_deg, task.dec_deg),
            primary_beam=primary_beam or None,
            noflag=noflag,
            baseline_average=baseline_average,
            minuvdist=minuvdist,
            verbose=verbose,
        )
        plot_updated = False
        if update_summary_plots:
            try:
                plot_updated = _maybe_update_candidate_summary_plot(task, task.out_file)
            except Exception:
                pass
        msg = 'ok' + (' (summary plot updated)' if plot_updated else '')
        return (str(task.out_file), msg, 0)
    except Exception as e:
        return (str(task.out_file), f'exception: {e}', 1)
    finally:
        # Clean up the unique temp directory and all its contents
        shutil.rmtree(unique_temp_dir, ignore_errors=True)


def make_client(args: argparse.Namespace) -> Client:
    if args.scheduler == 'existing':
        if not args.scheduler_address:
            raise RuntimeError('--scheduler-address required for existing scheduler')
        return Client(args.scheduler_address)
    elif args.scheduler == 'local':
        if LocalCluster is None:
            raise RuntimeError('LocalCluster not available')
        tpw = args.threads_per_worker if args.threads_per_worker is not None else args.cores
        cluster = LocalCluster(n_workers=args.n_workers, threads_per_worker=tpw, processes=True, dashboard_address=":0")
        return Client(cluster)
    elif args.scheduler == 'slurm':
        if SLURMCluster is None:
            raise RuntimeError('dask_jobqueue.SLURMCluster not available')
        jb_extra = []
        if args.queue:
            jb_extra.append(f"-p {args.queue}")
        if args.project:
            jb_extra.append(f"-A {args.project}")
        if args.job_extra.strip():
            for tok in args.job_extra.split(';'):
                tok = tok.strip()
                if tok:
                    jb_extra.append(tok)
        prologue = []
        if args.job_prologue.strip():
            prologue = [line.strip() for line in args.job_prologue.split(';') if line.strip()]
        cluster_kwargs = {
            "cores": args.cores,
            "memory": args.mem,
            "walltime": args.walltime,
            "job_extra_directives": jb_extra,
            "job_script_prologue": prologue,
            "local_directory": str(Path.cwd() / 'dask-worker-space'),
        }
        if args.python:
            cluster_kwargs["python"] = args.python
        cluster = SLURMCluster(**cluster_kwargs)
        cluster.scale(args.n_workers)
        return Client(cluster)
    else:
        raise RuntimeError(f"Unsupported scheduler: {args.scheduler}")

# ---------------- Main -------------------------------------------------------

def main(argv: Optional[List[str]] = None) -> int:
    args = parse_args(argv)
    sbid_dir = Path(args.data_root) / args.sbid

    # Catalogue
    cat_path = Path(args.catalogue) if args.catalogue else discover_catalogue(sbid_dir, args.sbid, args.kind, sbid_subdir=args.sbid_subdir)
    print(f"[INFO] Catalogue: {cat_path}", flush=True)

    rows = load_obs_catalogue(
        cat_path,
        min_snr=args.min_snr,
        only_source_id=args.source_id,
        min_dm=args.min_dm,
        min_wobs_ms=args.min_wobs_ms,
        max_cands=args.max_cands,
    )
    if not rows:
        print('[INFO] No rows to process after filtering; exiting.', flush=True)
        return 0

    # Parse fieldname from catalogue filename for output naming
    fieldname = parse_field_from_catalogue_path(cat_path) or 'field'

    # Build tasks with required naming components
    tasks = build_tasks(
        rows, sbid_dir, args.ms_glob_template,
        args.beam_scope, args.kind, args.match_arcsec,
        fieldname=fieldname, sbid=args.sbid, scan_scope=args.scan_scope,
        mode=args.mode, combined_dir=args.combined_dir,
    )
    if not tasks:
        print('[INFO] No tasks to run (no MS found for requested combos).', flush=True)
        return 0
    print(f"[INFO] Built {len(tasks)} tasks", flush=True)

    client = make_client(args)
    print(f"[INFO] Connected to scheduler: {client}", flush=True)

    completed = 0
    failures = 0

    if args.engine == "fastducc":
        from collections import defaultdict
        tasks_by_ms = defaultdict(list)
        for t in tasks:
            tasks_by_ms[t.ms_path].append(t)

        job_batches: List[Tuple[Path, List[ExtractTask]]] = []
        for ms_path, ms_tasks in tasks_by_ms.items():
            for idx in range(0, len(ms_tasks), args.max_cands_per_pass):
                job_batches.append((ms_path, ms_tasks[idx : idx + args.max_cands_per_pass]))

        print(
            f"[INFO] Engine: fastducc | Grouped {len(tasks)} candidate extraction(s) across "
            f"{len(tasks_by_ms)} MS file(s) into {len(job_batches)} batch job(s) "
            f"(max {args.max_cands_per_pass} cands/pass)",
            flush=True,
        )

        def submit_ms_batches(batches: List[Tuple[Path, List[ExtractTask]]]):
            nonlocal completed, failures
            if not batches:
                return
            futs = []
            for ms_p, b_tasks in batches:
                fut = client.submit(
                    run_ms_batch_fastducc,
                    ms_p,
                    b_tasks,
                    overwrite=args.overwrite,
                    dry_run=args.dry_run,
                    chunk_rows=args.chunk_rows,
                    pol=args.pol,
                    datacolumn=args.datacolumn,
                    minuvdist=args.minuvdist,
                    update_summary_plots=args.update_summary_plots,
                    retries=args.retries,
                )
                futs.append(fut)
            for f in as_completed(futs):
                batch_results = f.result()
                for out_file, msg, rc in batch_results:
                    status = 'OK' if rc == 0 else 'FAIL'
                    if rc != 0:
                        failures += 1
                    completed += 1
                    print(f"[{status}] {out_file}: {msg[:200]}", flush=True)

        batch = []
        for b in job_batches:
            batch.append(b)
            if len(batch) >= args.batch_size:
                submit_ms_batches(batch)
                batch = []
                if args.sleep_between_batches > 0:
                    time.sleep(args.sleep_between_batches)
        submit_ms_batches(batch)

    else:
        # Legacy dstools engine
        print(f"[INFO] Engine: dstools | Running {len(tasks)} individual task(s)", flush=True)
        batch = []
        def submit_batch(batch_tasks: List[ExtractTask]):
            nonlocal completed, failures
            if not batch_tasks:
                return
            futs = []
            for t in batch_tasks:
                fut = client.submit(
                    run_task, t,
                    overwrite=args.overwrite, dry_run=args.dry_run,
                    datacolumn=args.datacolumn, primary_beam=args.primary_beam,
                    noflag=args.noflag, baseline_average=args.baseline_average,
                    minuvdist=args.minuvdist, verbose=args.verbose,
                    update_summary_plots=args.update_summary_plots,
                    scratch_dir=args.scratch_dir,
                    retries=args.retries,
                )
                futs.append(fut)
            for f in as_completed(futs):
                out_file, msg, rc = f.result()
                status = 'OK' if rc == 0 else 'FAIL'
                if rc != 0:
                    failures += 1
                completed += 1
                print(f"[{status}] {out_file}: {msg[:200]}", flush=True)

        for t in tasks:
            batch.append(t)
            if len(batch) >= args.batch_size:
                submit_batch(batch)
                batch = []
                if args.sleep_between_batches > 0:
                    time.sleep(args.sleep_between_batches)
        submit_batch(batch)

    print(f"[DONE] completed={completed} failures={failures}", flush=True)
    return 0 if failures == 0 else 1

if __name__ == '__main__':
    raise SystemExit(main())

