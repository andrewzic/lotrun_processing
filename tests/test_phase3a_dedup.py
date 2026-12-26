"""Tests for Phase 3A orchestrator consolidation in lotrun_processing."""

from __future__ import annotations

import sys
from pathlib import Path
from unittest import mock

from astropy.table import Table

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src" / "casa"))
sys.path.insert(0, str(REPO_ROOT / "src" / "dstools"))

import clearcal_ms_beams  # noqa: E402
import extract_ds_orchestrator  # noqa: E402
import flagouter_ms_beams  # noqa: E402
import ms_tools  # noqa: E402
import plot_caltable  # noqa: E402
import quack_ms_beams  # noqa: E402
import unflag_ms_beams  # noqa: E402


def test_extract_ds_orchestrator_unified_args_and_catalogue(tmp_path: Path) -> None:
    """Unified extract_ds_orchestrator supports both processing and periodicity flags/columns."""
    args = extract_ds_orchestrator.parse_args(
        [
            "--sbid", "SB99999",
            "--data-root", str(tmp_path),
            "--kind", "nufft",
            "--engine", "fastducc",
            "--pol", "I",
            "--min-dm", "10.0",
            "--min-width-ms", "5.0",
            "--max-cands", "2",
            "--scratch-dir", str(tmp_path),
        ]
    )
    assert args.kind == "nufft"
    assert args.min_dm == 10.0
    assert args.min_wobs_ms == 5.0
    assert args.max_cands == 2
    assert args.scratch_dir == str(tmp_path)

    # Periodicity-style VOTable without scan_ids column
    vot = tmp_path / "cands.vot"
    Table(
        {
            "srcname": ["S_LOW_DM", "S_NARROW", "S_TOP", "S_MID", "S_THIRD"],
            "ra_deg": [180.0, 181.0, 182.0, 183.0, 184.0],
            "dec_deg": [-30.0, -30.0, -30.0, -30.0, -30.0],
            "snr": [20.0, 25.0, 30.0, 15.0, 10.0],
            "best_dm": [2.0, 50.0, 50.0, 50.0, 50.0],
            "period_s": [1.0, 1.0, 1.0, 1.0, 1.0],
            "best_duty_cycle": [0.1, 0.001, 0.01, 0.01, 0.01],
        }
    ).write(str(vot), format="votable")

    rows = extract_ds_orchestrator.load_obs_catalogue(
        vot, min_dm=10.0, min_wobs_ms=5.0, max_cands=2
    )
    assert [r["srcname"] for r in rows] == ["S_TOP", "S_MID"]
    assert all(r["scan_ids"] == ["combined"] for r in rows)


def test_plot_caltable_delegates_to_ms_tools() -> None:
    """plot_caltable.plot_solutions delegates to ms_tools.plot_solutions with coloraxis='baseline'."""
    with mock.patch.object(plot_caltable, "_plot_solutions") as mocked:
        plot_caltable.plot_solutions("foo.G0", "out_base")
    mocked.assert_called_once_with("foo.G0", "out_base", coloraxis="baseline")


def test_beam_ms_cli_wrappers_dry_run_and_beam_range() -> None:
    """Deduplicated CASA beam wrappers support --dry-run and default to beams 0..35."""
    called_beams = []

    def _fake_find(data_root, sbid, pattern, beam):
        called_beams.append(beam)
        return []

    with mock.patch.object(ms_tools, "find_ms_files", side_effect=_fake_find):
        for mod in (flagouter_ms_beams, quack_ms_beams, unflag_ms_beams, clearcal_ms_beams):
            called_beams.clear()
            rc = mod.main(["--sbid", "SB99999", "--dry-run"])
            assert rc == 0
            assert called_beams == list(range(0, 36))


def test_slurm_beam_wrapper_headers() -> None:
    """Slurm beam wrappers carry matching job names/log paths and OMP_NUM_THREADS."""
    slurm_dir = REPO_ROOT / "scripts" / "slurm"
    quack_txt = (slurm_dir / "run_quack_beams.sh").read_text(encoding="utf-8")
    flag_txt = (slurm_dir / "run_flagouter_beams.sh").read_text(encoding="utf-8")
    unflag_txt = (slurm_dir / "run_unflag_beams.sh").read_text(encoding="utf-8")
    assert "job-name=quack_ms" in quack_txt and "unflag_ms" not in quack_txt
    assert "job-name=flagouter_ms" in flag_txt and "unflag_ms" not in flag_txt
    for txt in (quack_txt, flag_txt, unflag_txt):
        assert "OMP_NUM_THREADS" in txt
