"""Targeted regression tests for Phase 1 P0 fixes in lotrun_processing."""

from __future__ import annotations

import ast
import sys
import types
from pathlib import Path
from unittest import mock

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT / "src" / "casa"))
sys.path.insert(0, str(REPO_ROOT / "src" / "dstools"))

import applycal_ms_beams  # noqa: E402
import ms_tools  # noqa: E402


def test_run_clearcal_calls_casatasks_without_name_error() -> None:
    """run_clearcal must invoke casatasks.clearcal without referencing undefined caltable."""
    fake_casatasks = types.ModuleType("casatasks")
    calls = []
    fake_casatasks.clearcal = lambda **kw: calls.append(kw)
    with mock.patch.dict(sys.modules, {"casatasks": fake_casatasks}):
        ms_tools.run_clearcal("dummy.ms")
    assert calls == [{"vis": "dummy.ms"}]


def test_run_quack_honours_quackinterval() -> None:
    """run_quack must forward its quackinterval argument for both beg and endb passes."""
    fake_casatasks = types.ModuleType("casatasks")
    calls = []
    fake_casatasks.flagdata = lambda **kw: calls.append(kw)
    with mock.patch.dict(sys.modules, {"casatasks": fake_casatasks}):
        ms_tools.run_quack("dummy.ms", quackinterval=15.0)
    assert len(calls) == 2
    assert calls[0]["quackmode"] == "beg" and calls[0]["quackinterval"] == 15.0
    assert calls[1]["quackmode"] == "endb" and calls[1]["quackinterval"] == 15.0


def test_applycal_ms_beams_ms_flag_no_unbound_local(tmp_path: Path) -> None:
    """applycal_ms_beams.main() must handle --ms without UnboundLocalError on os/re."""
    ms_dir = tmp_path / "SB99999.beam05.avg.ms"
    ms_dir.mkdir()
    argv = [
        "applycal_ms_beams.py",
        "--sbid",
        "SB99999",
        "--data-root",
        str(tmp_path),
        "--cal-dir",
        "cal",
        "--ms",
        str(ms_dir),
        "--dry-run",
    ]
    with mock.patch.object(sys, "argv", argv), mock.patch.object(
        applycal_ms_beams, "find_caltables", return_value=["cal/beam05.B0"]
    ):
        with pytest.raises(SystemExit) as exc:
            applycal_ms_beams.main()
    assert exc.value.code == 0


def test_extract_ds_orchestrator_uses_scoped_cleanup() -> None:
    """extract_ds_orchestrator.py must not invoke os.system('rm -r ...')."""
    src = (REPO_ROOT / "src" / "dstools" / "extract_ds_orchestrator.py").read_text(encoding="utf-8")
    tree = ast.parse(src)
    for node in ast.walk(tree):
        if isinstance(node, ast.Call) and isinstance(node.func, ast.Attribute):
            if node.func.attr == "system":
                raise AssertionError("extract_ds_orchestrator.py still calls .system(...)")
    assert "shutil.rmtree" in src
    assert 'ms_path.parent.glob(f"{ms_path.stem}*dstools-temp*.*ms")' in src


def test_no_mem_zero_in_download_scripts() -> None:
    """download_uvfits.sh and pipeline.sh must not default to forbidden --mem=0."""
    dl_sh = (REPO_ROOT / "scripts" / "utils" / "download_uvfits.sh").read_text(encoding="utf-8")
    pipe_sh = (REPO_ROOT / "pipelines" / "pipeline.sh").read_text(encoding="utf-8")
    assert "--mem=0" not in dl_sh
    assert "OMP_NUM_THREADS" in dl_sh
    assert "DOWNLOAD_MEM:-0" not in pipe_sh
