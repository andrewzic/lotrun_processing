#!/usr/bin/env python3
"""Thin wrapper around ``ms_tools.plot_solutions`` defaulting to ``coloraxis='baseline'``."""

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

from ms_tools import plot_solutions as _plot_solutions


def plot_solutions(caltable: str, figfile_base: str, *, coloraxis: str = "baseline"):
    """Plot phase and amplitude calibration solutions using CASA ``plotms``."""
    return _plot_solutions(caltable, figfile_base, coloraxis=coloraxis)
