"""Regression tests for BIGARRAY deletion-race safety and concat scan-completeness checks."""

from __future__ import annotations

import os
import stat
import subprocess
import sys
from pathlib import Path
from unittest import mock

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent
CASA_SRC = REPO_ROOT / "src" / "casa"
if str(CASA_SRC) not in sys.path:
    sys.path.insert(0, str(CASA_SRC))

import concat_ms_beams  # noqa: E402


def _make_ms_dir(path: Path) -> Path:
    path.mkdir(parents=True, exist_ok=True)
    (path / "table.dat").write_bytes(b"CASA_TABLE")
    return path


def _write_executable(path: Path, content: str) -> Path:
    path.write_text(content, encoding="utf-8")
    path.chmod(path.stat().st_mode | stat.S_IXUSR | stat.S_IXGRP | stat.S_IXOTH)
    return path


def test_run_uvsub_bigarray_survives_concurrent_delete_previous(tmp_path: Path) -> None:
    """Sequential wave execution of run_uvsub_beams.sh with --delete-previous must process every MS."""
    data_root = tmp_path / "data"
    sbid = "SB99901"
    scans = ["20251015035607", "20251015041114", "20251015042620"]
    beams = ["00", "01"]

    expected_inputs: list[Path] = []
    expected_outputs: list[Path] = []
    for scan in scans:
        for beam in beams:
            ms_in = _make_ms_dir(
                data_root / sbid / scan / f"cracoData.LTR.{sbid}.beam{beam}.{scan}.calG7.ms"
            )
            expected_inputs.append(ms_in)
            expected_outputs.append(ms_in.with_name(ms_in.name.replace(".ms", ".uvsub.ms")))

    # Stub module & apptainer so bash script executes without Slurm/Apptainer
    stub_bin = tmp_path / "bin"
    stub_bin.mkdir()
    _write_executable(stub_bin / "module", "#!/usr/bin/env bash\nexit 0\n")
    _write_executable(
        stub_bin / "apptainer",
        (
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "# Drop: exec --bind ... <sif> python3 <script>\n"
            "shift 5\n"
            "ms=''\n"
            "out_prefix='uvsub'\n"
            "del=0\n"
            "while (( $# > 0 )); do\n"
            "  case \"$1\" in\n"
            "    --ms) ms=\"$2\"; shift 2 ;;\n"
            "    --out-prefix) out_prefix=\"$2\"; shift 2 ;;\n"
            "    --delete-previous) del=1; shift ;;\n"
            "    *) shift ;;\n"
            "  esac\n"
            "done\n"
            "out=\"${ms%.ms}.${out_prefix}.ms\"\n"
            "mkdir -p \"${out}\"\n"
            "printf 'OUT' > \"${out}/table.dat\"\n"
            "if (( del == 1 )); then rm -rf \"${ms}\"; fi\n"
        ),
    )

    base_env = {k: v for k, v in os.environ.items() if not k.startswith("BASH_FUNC_")}
    base_env.update(
        {
            "PATH": f"{stub_bin}:{base_env.get('PATH', '')}",
            "SBID": sbid,
            "DATA_ROOT": str(data_root),
            "PATTERN": "20????????????/*beam*.20????????????.calB0.ms",
            "FLINT_CASA_SIF": str(tmp_path / "casa.sif"),
            "BIND_SRC": str(tmp_path),
            "SCRIPT_DIR": str(REPO_ROOT),
            "SCRIPT": str(REPO_ROOT / "src" / "casa" / "uvsub_ms_beams.py"),
            "INDEX": "7",
            "SELFCAL": "0",
            "OUT_PREFIX": "uvsub",
            "DELETE_PREVIOUS": "--delete-previous",
            "SLURM_JOB_ID": "12345",
        }
    )

    script_path = REPO_ROOT / "scripts" / "slurm" / "run_uvsub_beams.sh"
    for task_id in range(len(expected_inputs)):
        env = dict(base_env, SLURM_ARRAY_TASK_ID=str(task_id))
        res = subprocess.run(
            ["bash", str(script_path)],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"task {task_id} failed: stdout={res.stdout}\nstderr={res.stderr}"
        assert f"task {task_id}/{len(expected_inputs)}" in res.stdout

    for ms_in, ms_out in zip(expected_inputs, expected_outputs):
        assert not ms_in.exists(), f"input was not removed: {ms_in}"
        assert ms_out.is_dir(), f"missing uvsub output: {ms_out}"

    # Re-running an already-completed task skips cleanly
    rerun = subprocess.run(
        ["bash", str(script_path)],
        cwd=tmp_path,
        env=dict(base_env, SLURM_ARRAY_TASK_ID="2"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert rerun.returncode == 0
    assert "already removed and output exists" in rerun.stdout

    # Out-of-range task exits cleanly without error
    oob = subprocess.run(
        ["bash", str(script_path)],
        cwd=tmp_path,
        env=dict(base_env, SLURM_ARRAY_TASK_ID=str(len(expected_inputs))),
        capture_output=True,
        text=True,
        check=False,
    )
    assert oob.returncode == 0
    assert "nothing to do" in oob.stdout


def test_run_applycal_bigarray_survives_concurrent_delete_previous(tmp_path: Path) -> None:
    """Sequential wave execution of run_applycal_beams.sh with --delete-previous must process every MS."""
    data_root = tmp_path / "data"
    sbid = "SB99902"
    scans = ["20251015035607", "20251015041114", "20251015042620"]
    beams = ["00", "01"]

    expected_inputs: list[Path] = []
    expected_outputs: list[Path] = []
    for scan in scans:
        for beam in beams:
            ms_in = _make_ms_dir(
                data_root / sbid / scan / f"cracoData.LTR.{sbid}.beam{beam}.{scan}.calB0.ms"
            )
            expected_inputs.append(ms_in)
            expected_outputs.append(ms_in.with_name(ms_in.name.replace(".calB0.ms", ".calG7.ms")))

    stub_bin = tmp_path / "bin"
    stub_bin.mkdir()
    _write_executable(stub_bin / "module", "#!/usr/bin/env bash\nexit 0\n")
    fake_python = _write_executable(
        stub_bin / "fake_casa_python",
        (
            "#!/usr/bin/env bash\n"
            "set -euo pipefail\n"
            "shift # script path\n"
            "ms=''\n"
            "del=0\n"
            "while (( $# > 0 )); do\n"
            "  case \"$1\" in\n"
            "    --ms) ms=\"$2\"; shift 2 ;;\n"
            "    --delete-previous) del=1; shift ;;\n"
            "    *) shift ;;\n"
            "  esac\n"
            "done\n"
            "out=\"${ms%.calB0.ms}.calG${LAST_INDEX}.ms\"\n"
            "mkdir -p \"${out}\"\n"
            "printf 'OUT' > \"${out}/table.dat\"\n"
            "if (( del == 1 )); then rm -rf \"${ms}\"; fi\n"
        ),
    )

    base_env = {k: v for k, v in os.environ.items() if not k.startswith("BASH_FUNC_")}
    base_env.update(
        {
            "PATH": f"{stub_bin}:{base_env.get('PATH', '')}",
            "SBID": sbid,
            "DATA_ROOT": str(data_root),
            "PATTERN": "20????????????/*beam*.20????????????.calB0.ms",
            "CAL_DIR": "caltables",
            "EXTENSION": "G*",
            "LAST_INDEX": "7",
            "DELETE_PREVIOUS": "--delete-previous",
            "FLINT_CASA_SIF": str(tmp_path / "casa.sif"),
            "BIND_SRC": str(tmp_path),
            "SCRIPT_DIR": str(REPO_ROOT),
            "SCRIPT": str(REPO_ROOT / "src" / "casa" / "applycal_ms_beams.py"),
            "PYTHON": str(fake_python),
            "SLURM_JOB_ID": "12346",
        }
    )

    script_path = REPO_ROOT / "scripts" / "slurm" / "run_applycal_beams.sh"
    for task_id in range(len(expected_inputs)):
        env = dict(base_env, SLURM_ARRAY_TASK_ID=str(task_id))
        res = subprocess.run(
            ["bash", str(script_path)],
            cwd=tmp_path,
            env=env,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"task {task_id} failed: stdout={res.stdout}\nstderr={res.stderr}"
        assert f"task {task_id}/{len(expected_inputs)}" in res.stdout

    for ms_in, ms_out in zip(expected_inputs, expected_outputs):
        assert not ms_in.exists(), f"input was not removed: {ms_in}"
        assert ms_out.is_dir(), f"missing calibrated output: {ms_out}"

    rerun = subprocess.run(
        ["bash", str(script_path)],
        cwd=tmp_path,
        env=dict(base_env, SLURM_ARRAY_TASK_ID="1"),
        capture_output=True,
        text=True,
        check=False,
    )
    assert rerun.returncode == 0
    assert "already removed and output exists" in rerun.stdout


class TestConcatScanCompleteness:
    def test_auto_detect_passes_when_all_scans_present(self, tmp_path: Path) -> None:
        sbid = "SB99903"
        scans = ["20251015035607", "20251015041114", "20251015042620"]
        ms_list = [
            str(_make_ms_dir(tmp_path / sbid / s / f"cracoData.LTR.{sbid}.beam00.{s}.calG7.uvsub.ms"))
            for s in scans
        ]
        concat_ms_beams.validate_scan_completeness(
            ms_list,
            data_root=str(tmp_path),
            sbid=sbid,
            pattern="20????????????/*beam00*.calG7.uvsub.ms",
            beam=0,
        )

    def test_auto_detect_raises_when_scans_missing(self, tmp_path: Path) -> None:
        sbid = "SB99904"
        scans = ["20251015035607", "20251015041114", "20251015042620"]
        for s in scans:
            (tmp_path / sbid / s).mkdir(parents=True, exist_ok=True)
        present = [
            str(_make_ms_dir(tmp_path / sbid / s / f"cracoData.LTR.{sbid}.beam00.{s}.calG7.uvsub.ms"))
            for s in scans[:2]
        ]

        with pytest.raises(RuntimeError, match=r"found 2/3.*20251015042620"):
            concat_ms_beams.validate_scan_completeness(
                present,
                data_root=str(tmp_path),
                sbid=sbid,
                pattern="20????????????/*beam00*.calG7.uvsub.ms",
                beam=0,
            )

    def test_allow_partial_scans_overrides_failure(self, tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
        sbid = "SB99905"
        scans = ["20251015035607", "20251015041114"]
        for s in scans:
            (tmp_path / sbid / s).mkdir(parents=True, exist_ok=True)
        present = [
            str(_make_ms_dir(tmp_path / sbid / scans[0] / f"cracoData.LTR.{sbid}.beam00.{scans[0]}.calG7.uvsub.ms"))
        ]
        concat_ms_beams.validate_scan_completeness(
            present,
            data_root=str(tmp_path),
            sbid=sbid,
            pattern="20????????????/*beam00*.calG7.uvsub.ms",
            beam=0,
            allow_partial_scans=True,
        )
        assert "WARN:" in capsys.readouterr().out

    def test_cli_aborts_before_concat_or_delete_on_missing_scan(self, tmp_path: Path) -> None:
        sbid = "SB99906"
        scans = ["20251015035607", "20251015041114", "20251015042620"]
        for s in scans:
            (tmp_path / sbid / s).mkdir(parents=True, exist_ok=True)
        ms0 = _make_ms_dir(tmp_path / sbid / scans[0] / f"cracoData.LTR.{sbid}.beam00.{scans[0]}.calG7.uvsub.ms")

        argv = [
            "concat_ms_beams.py",
            "--sbid",
            sbid,
            "--data-root",
            str(tmp_path),
            "--out-subdir",
            "native_combined",
            "--pattern",
            "20????????????/*beam{beam:02d}*.calG7.uvsub.ms",
            "--beam",
            "0",
            "--no-timeaverage",
            "--delete-previous",
        ]
        with mock.patch.object(sys, "argv", argv), mock.patch.object(
            concat_ms_beams, "ensure_casa_concat", return_value=True
        ), mock.patch.object(concat_ms_beams, "do_concat") as mock_concat:
            with pytest.raises(SystemExit) as exc:
                concat_ms_beams.main()

        assert exc.value.code == 1
        mock_concat.assert_not_called()
        assert ms0.is_dir()

    def test_expected_scans_zero_disables_check(self, tmp_path: Path) -> None:
        sbid = "SB99907"
        for s in ("20251015035607", "20251015041114"):
            (tmp_path / sbid / s).mkdir(parents=True, exist_ok=True)
        concat_ms_beams.validate_scan_completeness(
            [],
            data_root=str(tmp_path),
            sbid=sbid,
            pattern="20????????????/*beam00*.calG7.uvsub.ms",
            beam=0,
            expected_scans=0,
        )
