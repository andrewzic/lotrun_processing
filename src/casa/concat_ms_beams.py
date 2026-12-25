#!/usr/bin/env python3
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
import argparse
import os
import shutil
import sys
from ms_tools import (
    find_ms_files,
    ensure_casa_concat,
    strip_scanid_from_path,
    do_concat,
    get_timebin,
    remove_ms_safely,
    delete_previous_ms_safely,
)

def parse_args():
    parser = argparse.ArgumentParser(description="Concatenate MS per beam for a given SBID.")
    parser.add_argument("--sbid", required=True, help="Scheduling Block ID, e.g., SB77974")
    parser.add_argument("--data-root", default="data", help="Root directory containing data/<SBID>")
    parser.add_argument("--out-root", default=None, help="Output root (default: same as --data-root)")
    parser.add_argument("--out-subdir", default=None, help="Subdirectory under out_root under which to place the concatenated data (default: None = no subdir)")
    parser.add_argument(
        "--pattern",
        default="*/*beam{beam:02d}*.avg.ms",
        help="Relative glob pattern under data-root/SBID (format string with {beam:02d})"
    )
    parser.add_argument("--beam", type=int, help="Single beam index to process (0..36)")
    parser.add_argument(
        "--beams",
        default="all",
        help='Comma-separated beam list (e.g., "0,1,2") or "all" for 0..36'
    )
    parser.add_argument("--clobber", action="store_true", help="Clobber pre-existing files before concatenation")
    parser.add_argument("--no-clobber", action="store_false", dest="clobber", help="Do not clobber pre-existing files before concatenation")
    parser.set_defaults(clobber=True)
    parser.add_argument(
        "--no-timeaverage",
        action="store_true",
        help="Disable time averaging/regridding with mstransform after concatenation"
    )
    parser.add_argument(
        "--delete-previous",
        action="store_true",
        help="Delete input per-scan MSs (and .flagversions) after concatenated output MS is verified on disk"
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="List planned operations without running concat"
    )
    return parser.parse_args()

def main():
    args = parse_args()

    if args.beam is not None:
        beams = [args.beam]
    else:
        beams = list(range(0, 36)) if args.beams == "all" else [int(x) for x in args.beams.split(",")]

    out_root = args.out_root or args.data_root
    out_subdir = args.out_subdir
    if out_subdir is not None:
        out_dir = os.path.join(out_root, args.sbid, out_subdir)
    else:
        out_dir = os.path.join(out_root, args.sbid)
    os.makedirs(out_dir, exist_ok=True)

    if not args.dry_run and not ensure_casa_concat():
        sys.exit(1)

    any_work = False
    for beam in beams:
        msnames = find_ms_files(args.data_root, args.sbid, args.pattern, beam)
        if not msnames:
            print(f"WARN: No MS found for SBID={args.sbid} beam={beam:02d} using pattern '{args.pattern}'")
            continue
        
        output_msname = strip_scanid_from_path(msnames[0], args.sbid, out_root, out_subdir=out_subdir)

        if os.path.exists(output_msname) and not args.clobber:
            print(f"WARN: Output MS {output_msname} exists and --no-clobber is set. Skipping beam {beam:02d}.")
            continue
        elif os.path.exists(output_msname) and args.clobber:
            print(f"INFO: Output MS {output_msname} exists and --clobber is set. Removing before concatenation.")
            remove_ms_safely(output_msname)
        print(f"Beam {beam:02d}: {len(msnames)} inputs")
        for m in msnames:
            print(f"  - {m}")
        print(f"  -> {output_msname}")

        if not args.dry_run:
            any_work = True
            if args.no_timeaverage:
                print("Time averaging disabled by --no-timeaverage flag.")
                do_concat(msnames, output_msname, timebin=None)
            else:
                # Assuming all ms are timebinned the same
                timebin = get_timebin(msnames[0])
                if timebin < 0.5:
                    print(f"Detected sub-second timebin ({timebin}s < 0.5s). Disabling time averaging to prevent metadata corruption.")
                    do_concat(msnames, output_msname, timebin=None)
                else:
                    timebin_str = f"{timebin}s"
                    do_concat(msnames, output_msname, timebin=timebin_str)

            if args.delete_previous:
                print(f"Cleaning up {len(msnames)} superseded input MS(s) after verified concat -> {output_msname}")
                for m in msnames:
                    delete_previous_ms_safely(m, output_msname)

    if not any_work and not args.dry_run:
        print("No concatenations performed (no inputs found).", file=sys.stderr)
        sys.exit(2)

if __name__ == "__main__":
    main()
