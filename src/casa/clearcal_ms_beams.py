#!/usr/bin/env python3
"""CASA CLI wrapper: clear calibration scratch columns per beam."""

import sys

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

from ms_tools import ensure_casa_applycal, run_beam_ms_cli, run_clearcal


def main(argv: list[str] | None = None) -> int:
    return run_beam_ms_cli(
        description="CASA: clearcal on MS files per beam (SBID-aware)",
        default_pattern="*/*beam{beam:02d}*.avg.ms",
        ensure_fn=ensure_casa_applycal,
        runner_fn=run_clearcal,
        skip_tar=False,
        argv=argv,
    )


if __name__ == "__main__":
    sys.exit(main())
