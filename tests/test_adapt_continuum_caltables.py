"""Unit tests for continuum self-calibration table adaptation."""

import os
import sys
import numpy as np
import pytest

# Allow direct import of src/casa modules
REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
CASA_SRC = os.path.join(REPO_ROOT, "src", "casa")
if CASA_SRC not in sys.path:
    sys.path.insert(0, CASA_SRC)

from adapt_continuum_caltables import (
    build_antenna_mapping,
    canonicalise_antenna_name,
    cluster_spw_timestamps,
    combine_dualpol_to_stokes_i,
    derive_output_ms_path,
    discover_continuum_caltables,
    extract_askapsoft_selfcal_gains,
    is_askapsoft_selfcal_path,
    parse_g_index,
    resolve_source_cal_dir,
)


class TestPolarisationCombination:
    def test_both_valid_phase_aligned(self):
        gx = np.array([[[1.02 * np.exp(1j * 0.2), 0.98 * np.exp(-1j * 0.1)]]])
        gy = np.array([[[0.96 * np.exp(1j * 0.21), 1.04 * np.exp(-1j * 0.09)]]])
        cparam = np.concatenate([gx, gy], axis=0)
        flag = np.zeros_like(cparam, dtype=bool)
        snr = np.array([[[20.0, 30.0]], [[24.0, 26.0]]])
        weight = np.array([[[1.0, 2.0]], [[3.0, 4.0]]])

        out_cp, out_fl, out_snr, out_wt, diag = combine_dualpol_to_stokes_i(
            cparam, flag, snr=snr, weight=weight
        )

        assert out_cp.shape == (2, 1, 2)
        np.testing.assert_allclose(out_cp[0], 0.5 * (gx[0] + gy[0]))
        assert not np.any(out_fl[0])
        assert np.all(out_fl[1])
        np.testing.assert_allclose(out_cp[1], 1.0 + 0.0j)
        np.testing.assert_allclose(out_snr[0], [[22.0, 28.0]])
        np.testing.assert_allclose(out_wt[0], [[2.0, 3.0]])
        assert diag["n_both_valid"] == 2
        assert diag["n_flagged"] == 0
        assert not diag["xy_phase_warning"]

    def test_single_pol_fallback_and_both_flagged(self):
        cparam = np.array(
            [
                [[2.0 + 0.0j, 1.0 + 0.0j, 1.5 + 0.0j, np.nan + 0.0j]],
                [[1.0 + 0.0j, 3.0 + 0.0j, 0.0 + 0.0j, 0.0 + 0.0j]],
            ],
            dtype=np.complex128,
        )
        # row 0: only X valid; row 1: only Y valid; row 2: Y is zero (invalid) -> only X;
        # row 3: X is NaN, Y is 0 -> both invalid -> flagged
        flag = np.array(
            [
                [[False, True, False, False]],
                [[True, False, False, False]],
            ],
            dtype=bool,
        )

        out_cp, out_fl, _, _, diag = combine_dualpol_to_stokes_i(cparam, flag)

        assert out_cp[0, 0, 0] == 2.0 + 0.0j
        assert not out_fl[0, 0, 0]
        assert out_cp[0, 0, 1] == 3.0 + 0.0j
        assert not out_fl[0, 0, 1]
        assert out_cp[0, 0, 2] == 1.5 + 0.0j
        assert not out_fl[0, 0, 2]
        assert out_cp[0, 0, 3] == 1.0 + 0.0j
        assert out_fl[0, 0, 3]
        assert diag["n_only_x"] == 2
        assert diag["n_only_y"] == 1
        assert diag["n_flagged"] == 1

    def test_exact_cancellation_flags_and_resets_to_unity(self):
        cparam = np.array([[[1.0 + 0.0j]], [[-1.0 + 0.0j]]], dtype=np.complex128)
        flag = np.zeros_like(cparam, dtype=bool)
        out_cp, out_fl, _, _, diag = combine_dualpol_to_stokes_i(cparam, flag)

        assert out_fl[0, 0, 0]
        assert out_cp[0, 0, 0] == 1.0 + 0.0j
        assert diag["xy_phase_warning"]


class TestAntennaMapping:
    def test_canonicalise_askap_names(self):
        assert canonicalise_antenna_name("ak01", "ASKAP") == "ak01"
        assert canonicalise_antenna_name("AK6", "ASKAP") == "ak06"
        assert canonicalise_antenna_name("1", "ak01") == "ak01"
        assert canonicalise_antenna_name("24", "ak24") == "ak24"
        assert canonicalise_antenna_name("7", "") == "ak07"

    def test_remapping_reordered_subset_with_positions(self):
        src_names = ["ak01", "ak02", "ak03", "ak04"]
        src_stats = ["ASKAP"] * 4
        src_pos = np.array(
            [[100.0, 0.0, 0.0], [200.0, 0.0, 0.0], [300.0, 0.0, 0.0], [400.0, 0.0, 0.0]]
        )
        # CRACO has subset in different order, numeric NAME with akXX in STATION
        dst_names = ["3", "1"]
        dst_stats = ["ak03", "ak01"]
        dst_pos = np.array([[300.0, 0.0, 0.0], [100.0, 0.0, 0.0]])

        mapping = build_antenna_mapping(
            src_names, src_stats, src_pos, dst_names, dst_stats, dst_pos
        )
        assert mapping == {0: 1, 2: 0}

    def test_position_mismatch_raises(self):
        src_pos = np.array([[100.0, 0.0, 0.0]])
        dst_pos = np.array([[105.0, 0.0, 0.0]])
        with pytest.raises(ValueError, match="position mismatch"):
            build_antenna_mapping(
                ["ak01"], ["ASKAP"], src_pos, ["1"], ["ak01"], dst_pos, pos_tol_m=1.0
            )


class TestSpwTimestampClustering:
    def test_clusters_jittered_spw_centroids_and_missing_slot(self):
        # 3 slots at ~1000, 1300, 1600 s; SPW 1 missing middle slot; SPWs jittered by +/- 10s
        times = np.array([1000.0, 1300.0, 1600.0, 1008.0, 1592.0, 995.0, 1305.0, 1603.0])
        spws = np.array([0, 0, 0, 1, 1, 2, 2, 2])

        slot_times, row_slots = cluster_spw_timestamps(times, spws)

        assert len(slot_times) == 3
        np.testing.assert_array_equal(row_slots, [0, 1, 2, 0, 2, 0, 1, 2])
        assert abs(slot_times[0] - 1000.0) < 10.0
        assert abs(slot_times[1] - 1302.5) < 10.0
        assert abs(slot_times[2] - 1600.0) < 10.0


class TestDiscoveryAndNaming:
    def test_numeric_g_sorting_and_failed_flag(self, tmp_path):
        parent = tmp_path / "continuum_visibilities"
        caldir = parent / "caltables"
        caldir.mkdir(parents=True)
        (caldir / "bad").mkdir()

        # Create G1, G2, G10 out of order plus unrelated beam
        for name in [
            "scienceData.SB82418.beam00_selfcal10_ap.G10",
            "scienceData.SB82418.beam00_selfcal2_p.G2",
            "scienceData.SB82418.beam00_selfcal1_p.G1",
            "scienceData.SB82418.beam01_selfcal1_p.G1",
        ]:
            (caldir / name).mkdir()

        flag_file = parent / "beam00_selfcal_failed.flag"
        flag_file.write_text("LAST_SUCCESSFUL_INDEX=10\n")

        tables, found_flag = discover_continuum_caltables(str(caldir), beam=0)
        assert [parse_g_index(p) for p in tables] == [1, 2, 10]
        assert found_flag == str(flag_file)

    def test_derive_output_ms_path(self):
        p = "/data/SB82418/20260220224148/cracoData.SB82418.beam00.20260220224148.calB0.ms"
        assert (
            derive_output_ms_path(p, 1)
            == "/data/SB82418/20260220224148/cracoData.SB82418.beam00.20260220224148.calG1.ms"
        )
        assert (
            derive_output_ms_path(p, 1, output_suffix="selfcal_1")
            == "/data/SB82418/20260220224148/cracoData.SB82418.beam00.20260220224148.selfcal_1.ms"
        )

    def test_discover_askapsoft_nested_field_and_flat(self, tmp_path):
        cal_root = tmp_path / "SB82436" / "CalibrationTables"
        field_dir = cal_root / "LTR_1840-0516"
        field_dir.mkdir(parents=True)

        tab0 = field_dir / "calparameters.selfcal.LTR_1840-0516.SB82436.LTR_1840-0516.beam00.tab"
        tab10 = field_dir / "calparameters.selfcal.LTR_1840-0516.SB82436.LTR_1840-0516.beam10.tab"
        tab0.mkdir()
        tab10.mkdir()
        # Unrelated bandpass table should not be picked up
        (cal_root / "calparameters.1934_bp.SB82435.tab").mkdir()

        # Discovering from CalibrationTables finds nested <field>/calparameters.selfcal.*
        tables, flag = discover_continuum_caltables(str(cal_root), beam=0)
        assert tables == [str(tab0)]
        assert flag is None
        assert is_askapsoft_selfcal_path(tables[0])

        # Discovering directly from CalibrationTables/<field> also works
        tables_direct, _ = discover_continuum_caltables(str(field_dir), beam=10)
        assert tables_direct == [str(tab10)]

        # Auto-resolution prefers CalibrationTables when selfcal .tab exists
        resolved = resolve_source_cal_dir(str(tmp_path), "SB82436", "auto", beam=0)
        assert resolved == str(cal_root)

    def test_resolve_auto_falls_back_to_casa_caltables(self, tmp_path):
        cal_root = tmp_path / "SB82418" / "CalibrationTables"
        cal_root.mkdir(parents=True)
        (cal_root / "calparameters.1934_bp.SB82417.tab").mkdir()

        casa_dir = tmp_path / "SB82418" / "continuum_visibilities" / "caltables"
        casa_dir.mkdir(parents=True)
        (casa_dir / "scienceData.SB82418.beam00_selfcal1_p.G1").mkdir()

        resolved = resolve_source_cal_dir(str(tmp_path), "SB82418", "auto", beam=0)
        assert resolved == str(casa_dir)


class TestAskapsoftSelfcalExtraction:
    def test_extracts_slot_zero_for_nonzero_beam_and_converts_mjd_days(self):
        n_time, n_beam, n_ant, n_pol = 3, 36, 4, 2
        gain = np.ones((n_time, n_beam, n_ant, n_pol), dtype=np.complex64)
        valid = np.zeros((n_time, n_beam, n_ant, n_pol), dtype=bool)

        # ASKAPsoft per-beam selfcal tables store data in beam slot 0 even for beam10
        gain[:, 0, 0:3, 0] = np.exp(1j * 0.25)
        gain[:, 0, 0:3, 1] = np.exp(1j * 0.27)
        valid[:, 0, 0:3, :] = True
        # Antenna 3 is invalid across all timestamps
        times_d = np.array([61093.0, 61093.0 + 70.0 / 86400.0, 61093.0 + 140.0 / 86400.0])

        row_t, row_dt, cparam, flag, ant_ids, out_nant, slot = extract_askapsoft_selfcal_gains(
            gain, valid, times_d, time_units="d", beam=10
        )

        assert slot == 0
        assert out_nant == 4
        assert cparam.shape == (2, 1, n_time * n_ant)
        assert flag.shape == (2, 1, n_time * n_ant)
        np.testing.assert_allclose(row_t[:4], 61093.0 * 86400.0)
        np.testing.assert_allclose(row_dt, 70.0, atol=1e-3)
        np.testing.assert_array_equal(ant_ids[:4], [0, 1, 2, 3])
        # Antenna 3 flagged, antennas 0..2 unflagged
        assert np.all(~flag[:, 0, 0:3])
        assert np.all(flag[:, 0, 3])

        # Verify downstream Stokes-I reduction
        out_cp, out_fl, _, _, diag = combine_dualpol_to_stokes_i(cparam, flag)
        assert diag["n_both_valid"] == 9
        assert diag["n_flagged"] == 3
        assert np.all(out_fl[1])
        expected_gi = 0.5 * (np.exp(1j * 0.25) + np.exp(1j * 0.27))
        np.testing.assert_allclose(out_cp[0, 0, 0], expected_gi, rtol=1e-5)

    def test_unsupported_time_unit_raises(self):
        gain = np.ones((2, 2, 2, 2), dtype=np.complex64)
        valid = np.ones((2, 2, 2, 2), dtype=bool)
        with pytest.raises(ValueError, match="Unsupported TIME QuantumUnits"):
            extract_askapsoft_selfcal_gains(gain, valid, np.array([1.0, 2.0]), time_units="hr")
