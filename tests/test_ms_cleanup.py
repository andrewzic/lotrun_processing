"""Unit tests for safe intermediate MeasurementSet cleanup helpers."""

import os
import sys
import pytest

# Allow direct import of src/casa modules
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CASA_SRC = os.path.join(REPO_ROOT, "src", "casa")
if CASA_SRC not in sys.path:
    sys.path.insert(0, CASA_SRC)

import ms_tools
from ms_tools import (
    delete_previous_ms_safely,
    is_protected_ms_path,
    remove_ms_safely,
    validate_and_clean_ms,
    verify_ms_nonempty,
)


def _make_fake_ms(path, table_dat_content=b"CASA_TABLE_DATA", with_flagversions=True):
    """Create a fake MS directory with optional non-empty table.dat and .flagversions."""
    os.makedirs(path, exist_ok=True)
    if table_dat_content is not None:
        with open(os.path.join(path, "table.dat"), "wb") as f:
            f.write(table_dat_content)
    if with_flagversions:
        fv = f"{path}.flagversions"
        os.makedirs(fv, exist_ok=True)
        with open(os.path.join(fv, "FLAG_VERSION_LIST"), "w") as f:
            f.write("original\n")
    return path


class TestProtectedPaths:
    @pytest.mark.parametrize(
        "path",
        [
            "/data/SB12345/20250101000000/scan.beam00.uvfits",
            "/data/SB12345/20250101000000/scan.beam00.UVFITS",
            "/data/SB12345/continuum_images/beam00.ms",
            "/data/SB12345/cont_combined/caltables/beam00.G1",
            "/data/SB12345/caltables_from_continuum/beam00.G1",
            "/data/SB12345/native_combined/beam00.selfcal_0.ms",
        ],
    )
    def test_protected_paths_detected(self, path):
        assert is_protected_ms_path(path) is True

    @pytest.mark.parametrize(
        "path",
        [
            "/data/SB12345/20250101000000/cracoData.SB12345.beam00.20250101000000.calB0.ms",
            "/data/SB12345/20250101000000/cracoData.SB12345.beam00.20250101000000.calG1.ms",
            "/data/SB12345/20250101000000/cracoData.SB12345.beam00.20250101000000.calG2.uvsub.ms",
        ],
    )
    def test_per_scan_ms_not_protected(self, path):
        assert is_protected_ms_path(path) is False


class TestVerifyMsNonempty:
    def test_missing_dir_is_false(self, tmp_path):
        assert verify_ms_nonempty(str(tmp_path / "missing.ms")) is False

    def test_empty_dir_is_false(self, tmp_path):
        ms = tmp_path / "empty.ms"
        ms.mkdir()
        assert verify_ms_nonempty(str(ms)) is False

    def test_zero_byte_table_dat_is_false(self, tmp_path):
        ms = _make_fake_ms(str(tmp_path / "zero.ms"), table_dat_content=b"", with_flagversions=False)
        assert verify_ms_nonempty(ms) is False

    def test_nonempty_table_dat_is_true(self, tmp_path):
        ms = _make_fake_ms(str(tmp_path / "ok.ms"), table_dat_content=b"header", with_flagversions=False)
        assert verify_ms_nonempty(ms) is True


class TestRemoveMsSafely:
    def test_removes_dir_and_flagversions(self, tmp_path):
        ms = _make_fake_ms(str(tmp_path / "scan.calG1.ms"), with_flagversions=True)
        assert os.path.isdir(ms)
        assert os.path.isdir(f"{ms}.flagversions")

        remove_ms_safely(ms)

        assert not os.path.exists(ms)
        assert not os.path.exists(f"{ms}.flagversions")

    def test_unlinks_symlink_without_touching_target(self, tmp_path):
        target_ms = _make_fake_ms(str(tmp_path / "target.ms"), with_flagversions=True)
        target_fv = f"{target_ms}.flagversions"
        link_ms = str(tmp_path / "link.ms")
        link_fv = f"{link_ms}.flagversions"
        os.symlink(target_ms, link_ms)
        os.symlink(target_fv, link_fv)

        remove_ms_safely(link_ms)

        assert not os.path.lexists(link_ms)
        assert not os.path.lexists(link_fv)
        assert os.path.isdir(target_ms)
        assert os.path.isfile(os.path.join(target_ms, "table.dat"))
        assert os.path.isdir(target_fv)
        assert os.path.isfile(os.path.join(target_fv, "FLAG_VERSION_LIST"))

    def test_unlinks_dangling_symlink(self, tmp_path):
        link_ms = str(tmp_path / "dangling.ms")
        link_fv = f"{link_ms}.flagversions"
        os.symlink(str(tmp_path / "does_not_exist.ms"), link_ms)
        os.symlink(str(tmp_path / "does_not_exist.ms.flagversions"), link_fv)

        remove_ms_safely(link_ms)

        assert not os.path.lexists(link_ms)
        assert not os.path.lexists(link_fv)


class TestDeletePreviousMsSafely:
    def test_deletes_on_verified_output(self, tmp_path):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = _make_fake_ms(str(scan_dir / "beam00.calG2.ms"), with_flagversions=False)

        deleted = delete_previous_ms_safely(inp, out)

        assert deleted is True
        assert not os.path.exists(inp)
        assert not os.path.exists(f"{inp}.flagversions")
        assert os.path.isdir(out)

    def test_preserves_input_when_output_missing(self, tmp_path):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = str(scan_dir / "beam00.calG2.ms")

        with pytest.raises(RuntimeError, match="missing or empty"):
            delete_previous_ms_safely(inp, out)

        assert os.path.isdir(inp)
        assert os.path.isdir(f"{inp}.flagversions")

    def test_preserves_input_when_output_empty(self, tmp_path):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = _make_fake_ms(str(scan_dir / "beam00.calG2.ms"), table_dat_content=b"", with_flagversions=False)

        with pytest.raises(RuntimeError, match="missing or empty"):
            delete_previous_ms_safely(inp, out)

        assert os.path.isdir(inp)
        assert os.path.isdir(f"{inp}.flagversions")

    def test_refuses_protected_path(self, tmp_path):
        native_dir = tmp_path / "SB12345" / "native_combined"
        inp = _make_fake_ms(str(native_dir / "beam00.selfcal_0.ms"), with_flagversions=True)
        out = _make_fake_ms(str(native_dir / "beam00.selfcal_0.uvsub.ms"), with_flagversions=False)

        deleted = delete_previous_ms_safely(inp, out)

        assert deleted is False
        assert os.path.isdir(inp)
        assert os.path.isdir(f"{inp}.flagversions")

    def test_refuses_same_input_and_output(self, tmp_path):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        ms = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)

        deleted = delete_previous_ms_safely(ms, ms)

        assert deleted is False
        assert os.path.isdir(ms)


class TestValidateAndCleanMs:
    def test_deletes_input_when_rows_match(self, tmp_path, monkeypatch):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = _make_fake_ms(str(scan_dir / "beam00.calG2.ms"), with_flagversions=False)
        monkeypatch.setattr(ms_tools, "_ms_nrows", lambda _p: 42)

        assert validate_and_clean_ms(inp, out, delete_previous=True) is True
        assert not os.path.exists(inp)
        assert not os.path.exists(f"{inp}.flagversions")

    def test_preserves_input_when_delete_previous_false(self, tmp_path, monkeypatch):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = _make_fake_ms(str(scan_dir / "beam00.calG2.ms"), with_flagversions=False)
        monkeypatch.setattr(ms_tools, "_ms_nrows", lambda _p: 42)

        assert validate_and_clean_ms(inp, out, delete_previous=False) is True
        assert os.path.isdir(inp)
        assert os.path.isdir(f"{inp}.flagversions")

    def test_preserves_input_on_row_mismatch(self, tmp_path, monkeypatch):
        scan_dir = tmp_path / "SB12345" / "20250101000000"
        inp = _make_fake_ms(str(scan_dir / "beam00.calG1.ms"), with_flagversions=True)
        out = _make_fake_ms(str(scan_dir / "beam00.calG2.ms"), with_flagversions=False)
        counts = {inp: 42, out: 10}
        monkeypatch.setattr(ms_tools, "_ms_nrows", lambda p: counts[p])

        with pytest.raises(RuntimeError, match="Row count mismatch"):
            validate_and_clean_ms(inp, out, delete_previous=True)

        assert os.path.isdir(inp)
        assert os.path.isdir(f"{inp}.flagversions")
