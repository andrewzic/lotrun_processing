#!/usr/bin/env python3
"""CASA CLI wrapper: unflag all flags per beam."""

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

from ms_tools import ensure_casa_flagdata, run_beam_ms_cli, run_unflag


def main(argv: list[str] | None = None) -> int:
    return run_beam_ms_cli(
        description="CASA: flagdata(mode='unflag') on MS files per beam (SBID-aware)",
        default_pattern="*/scienceData*beam{beam:02d}*.ms",
        ensure_fn=ensure_casa_flagdata,
        runner_fn=run_unflag,
        skip_tar=True,
        argv=argv,
    )


if __name__ == "__main__":
    sys.exit(main())
