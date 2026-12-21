#!/usr/bin/env python3
"""Retrospective phase-only astrometric self-calibration against RACS-low 3.

Solves a single-SPW phase-only G Jones table on a final 10s-averaged CRACO
selfcal MS (whose MODEL_DATA has been populated from RACS-low 3) and applies
the astrometric phase correction to both:
  1. The 10s selfcal MS -> ``<cont_ms>.racs_cal.ms`` (for continuum re-imaging)
  2. The full-time-resolution ``native_combined/*.uvsub.ms`` (in-place via
     validated atomic split + swap so disk usage stays constant).
"""

from __future__ import annotations

import argparse
import os
import shutil
import sys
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

from ms_tools import (
    _ms_nrows,
    check_caltable_quality,
    has_model_column,
    remove_ms_safely,
)

# Distinct exit code when QC fails (native MS left untouched).
EXIT_QC_FAILED = 43


def parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Solve phase-only RACS astrometric gains on 10s selfcal MS and apply to native_combined MS."
    )
    p.add_argument("--cont-ms", required=True, help="Final 10s selfcal MS with MODEL_DATA populated.")
    p.add_argument("--caltable", required=True, help="Output CASA G Jones caltable path.")
    p.add_argument("--cont-out-ms", default="", help="Optional output path for RACS-calibrated 10s MS.")
    p.add_argument("--native-ms", default="", help="Optional native_combined uvsub MS to update in-place.")
    p.add_argument("--solint", default="inf", help="CASA gaincal solint (default: 'inf').")
    p.add_argument("--combine", default="scan", help="CASA gaincal combine axes (default: 'scan').")
    p.add_argument("--field", default="", help="CASA field selection.")
    p.add_argument("--spw", default="", help="CASA spw selection.")
    p.add_argument("--refant", default="", help="CASA reference antenna.")
    p.add_argument("--minsnr", type=float, default=0.0, help="CASA gaincal minsnr (default: 0.0).")
    p.add_argument("--uvrange", default=">200m", help="CASA gaincal uvrange (default: '>200m').")
    p.add_argument(
        "--applymode",
        default="calonly",
        choices=("calonly", "calflag"),
        help="CASA applycal applymode when applying astrometric phase table (default: 'calonly').",
    )
    p.add_argument(
        "--interp",
        default="linear,nearest",
        help="CASA applycal interpolation mode (default: 'linear,nearest').",
    )
    return p.parse_args()


def _log_phase_summary(caltable: str) -> None:
    """Print phase solution statistics (median and RMS phase in degrees)."""
    import numpy as np
    from casatools import table

    tb = table()
    tb.open(caltable)
    try:
        cparam = tb.getcol("CPARAM")  # (npol, nchan, nrow)
        flag = tb.getcol("FLAG")
    finally:
        tb.close()

    valid = (~flag[0]) & np.isfinite(cparam[0]) & (np.abs(cparam[0]) > 0)
    if not np.any(valid):
        print("Phase summary: no unflagged solutions in pol 0.")
        return

    phases_deg = np.angle(cparam[0][valid], deg=True)
    print(
        f"Phase summary (pol 0): n_valid={int(np.sum(valid))}/{int(valid.size)}, "
        f"med|phase|={float(np.median(np.abs(phases_deg))):.2f} deg, "
        f"rms_phase={float(np.sqrt(np.mean(phases_deg**2))):.2f} deg, "
        f"max|phase|={float(np.max(np.abs(phases_deg))):.2f} deg"
    )


def _apply_and_split(
    ms_path: str,
    caltable: str,
    out_ms: str,
    applymode: str,
    interp: str,
) -> None:
    """Apply caltable to ms_path and split CORRECTED_DATA to out_ms, validating row count."""
    from casatasks import applycal, split

    print(
        f"[{datetime.now().isoformat()}] applycal: vis={ms_path}, gaintable={caltable}, "
        f"applymode={applymode}, interp={interp}"
    )
    applycal(
        vis=ms_path,
        gaintable=[caltable],
        gainfield=[""],
        interp=[interp],
        applymode=applymode,
        calwt=False,
        flagbackup=False,
    )

    remove_ms_safely(out_ms)
    print(f"[{datetime.now().isoformat()}] split: vis={ms_path} -> {out_ms} (datacolumn='corrected')")
    split(vis=ms_path, outputvis=out_ms, datacolumn="corrected")

    old_rows = _ms_nrows(ms_path)
    new_rows = _ms_nrows(out_ms)
    if old_rows != new_rows or new_rows == 0:
        raise RuntimeError(
            f"Validation failed after split: {ms_path} has {old_rows} rows, {out_ms} has {new_rows}."
        )
    print(f"[{datetime.now().isoformat()}] Validated row count: {new_rows} rows.")


def _apply_inplace_atomic(
    ms_path: str,
    caltable: str,
    applymode: str,
    interp: str,
) -> None:
    """Apply caltable to ms_path and atomically replace ms_path with clean split MS."""
    ms_clean = ms_path.rstrip("/")
    tmp_ms = f"{ms_clean}.racs_tmp.ms"
    old_ms = f"{ms_clean}.pre_racs_old.ms"

    remove_ms_safely(tmp_ms, ignore_errors=True)
    remove_ms_safely(old_ms, ignore_errors=True)

    _apply_and_split(
        ms_path=ms_clean,
        caltable=caltable,
        out_ms=tmp_ms,
        applymode=applymode,
        interp=interp,
    )

    # Atomic swap: move original aside -> move validated tmp into place -> delete old
    os.rename(ms_clean, old_ms)
    try:
        os.rename(tmp_ms, ms_clean)
    except Exception:
        # Roll back immediately if final rename fails
        if not os.path.exists(ms_clean) and os.path.exists(old_ms):
            os.rename(old_ms, ms_clean)
        raise

    remove_ms_safely(old_ms)
    # Clean any stale flagversions left over from original MS
    if os.path.exists(f"{ms_clean}.flagversions"):
        remove_ms_safely(f"{ms_clean}.flagversions", ignore_errors=True)
    print(f"[{datetime.now().isoformat()}] Atomic in-place RACS-cal complete: {ms_clean}")


def main() -> int:
    from casatasks import gaincal

    args = parse_args()
    cont_ms = args.cont_ms.rstrip("/")
    caltable = args.caltable.rstrip("/")

    if not os.path.isdir(cont_ms):
        raise FileNotFoundError(f"Continuum MS not found: {cont_ms}")
    if not has_model_column(cont_ms):
        raise ValueError(f"MODEL_DATA column missing in {cont_ms}; run skymodel_predict.py first.")

    os.makedirs(os.path.dirname(os.path.abspath(caltable)), exist_ok=True)
    remove_ms_safely(caltable, ignore_errors=True)

    print(
        f"[{datetime.now().isoformat()}] Solving phase-only RACS astrometric gains: "
        f"vis={cont_ms}, caltable={caltable}, solint={args.solint}, combine={args.combine}, "
        f"uvrange={args.uvrange}, minsnr={args.minsnr}"
    )
    gaincal(
        vis=cont_ms,
        caltable=caltable,
        field=args.field,
        spw=args.spw,
        solint=args.solint,
        combine=args.combine,
        refant=args.refant,
        minsnr=args.minsnr,
        gaintype="G",
        calmode="p",
        uvrange=args.uvrange,
    )

    qc_report_path = f"{caltable}.qc_report.log"
    qc_passed = os.path.isdir(caltable) and check_caltable_quality(caltable, qc_report_path)

    if not qc_passed:
        print(f"[{datetime.now().isoformat()}] WARN: Retrospective RACS caltable failed QC: {caltable}")
        if os.path.exists(caltable):
            bad_dir = os.path.join(os.path.dirname(os.path.abspath(caltable)), "bad")
            os.makedirs(bad_dir, exist_ok=True)
            dest = os.path.join(bad_dir, os.path.basename(caltable))
            remove_ms_safely(dest, ignore_errors=True)
            shutil.move(caltable, dest)
            print(f"Moved bad caltable -> {dest}")
        return EXIT_QC_FAILED

    _log_phase_summary(caltable)

    if args.cont_out_ms:
        _apply_and_split(
            ms_path=cont_ms,
            caltable=caltable,
            out_ms=args.cont_out_ms.rstrip("/"),
            applymode=args.applymode,
            interp=args.interp,
        )

    if args.native_ms:
        if not os.path.isdir(args.native_ms):
            raise FileNotFoundError(f"Native MS not found: {args.native_ms}")
        _apply_inplace_atomic(
            ms_path=args.native_ms,
            caltable=caltable,
            applymode=args.applymode,
            interp=args.interp,
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
