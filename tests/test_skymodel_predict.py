"""Unit tests for Round 0 sky-model parsing, DFT prediction, and G0 discovery."""

import math
import os
import sys
from pathlib import Path

import numpy as np
import pytest

REPO_ROOT = os.path.abspath(os.path.join(os.path.dirname(__file__), ".."))
SKYMODEL_SRC = os.path.join(REPO_ROOT, "src", "skymodel")
CASA_SRC = os.path.join(REPO_ROOT, "src", "casa")
for p in (SKYMODEL_SRC, CASA_SRC):
    if p not in sys.path:
        sys.path.insert(0, p)

from adapt_continuum_caltables import discover_continuum_caltables, parse_g_index
from skymodel_predict import (
    _compute_lmn,
    _dft_chunk_numpy,
    _load_prefiltered_fits_table,
    evaluate_component_spectra,
    parse_bbs_calibrate_model,
    parse_beam_number,
)


def test_parse_beam_number_from_craco_and_sciencedata_names():
    assert parse_beam_number(Path("cracoData.LTR_1840-0516.SB82436.beam05.avg.calB0.ms")) == 5
    assert parse_beam_number(Path("scienceData.SB82436.beam17_averaged_cal.leakage.ms")) == 17
    assert parse_beam_number(Path("anything.ms"), explicit_beam=12) == 12


def test_parse_bbs_calibrate_model_and_spectra(tmp_path):
    model_file = tmp_path / "test.calibrate.txt"
    model_file.write_text(
        "Format = Name, Type, Ra, Dec, I, SpectralIndex, LogarithmicSI, "
        "ReferenceFrequency='800000000.0', MajorAxis, MinorAxis, Orientation\n"
        "SRC1,POINT,18:00:00.0,-30.00.00.0,1.5,[-0.8,0.1],true,800000000.0,,,\n"
        "SRC2,GAUSSIAN,18:01:00.0,+05.30.00.0,2.0,[-0.5,0.0],true,800000000.0,10.0,5.0,45.0,\n"
    )
    model = parse_bbs_calibrate_model(model_file)
    assert len(model["flux_jy"]) == 2
    assert not model["is_gauss"][0]
    assert model["is_gauss"][1]
    assert math.isclose(math.degrees(model["ra_rad"][0]), 270.0, rel_tol=1e-9)
    assert math.isclose(math.degrees(model["dec_rad"][0]), -30.0, rel_tol=1e-9)
    assert math.isclose(math.degrees(model["dec_rad"][1]), 5.5, rel_tol=1e-9)
    assert math.isclose(math.degrees(model["maj_rad"][1]) * 3600.0, 10.0, rel_tol=1e-9)
    assert math.isclose(math.degrees(model["min_rad"][1]) * 3600.0, 5.0, rel_tol=1e-9)
    assert math.isclose(math.degrees(model["pa_rad"][1]), 45.0, rel_tol=1e-9)

    freqs = np.array([800e6, 1000e6])
    spectra = evaluate_component_spectra(model, freqs)
    assert math.isclose(spectra[0, 0], 1.5, rel_tol=1e-12)
    # flint convention: S = S0 * x**alpha * exp(beta * ln(x)**2)
    lr = math.log(1.25)
    expected_s0_1g = 1.5 * math.exp(-0.8 * lr + 0.1 * lr * lr)
    assert math.isclose(spectra[0, 1], expected_s0_1g, rel_tol=1e-12)
    assert math.isclose(spectra[1, 1], 2.0 * (1.25 ** -0.5), rel_tol=1e-12)


def test_dft_point_source_at_phase_centre():
    ra0 = math.radians(180.0)
    dec0 = math.radians(-20.0)
    l, m, n = _compute_lmn(np.array([ra0]), np.array([dec0]), ra0, dec0)
    np.testing.assert_allclose([l[0], m[0], n[0]], [0.0, 0.0, 1.0], atol=1e-15)

    uvw = np.array([[100.0, -50.0, 20.0], [0.0, 0.0, 0.0]])
    freqs_over_c = np.array([887.5e6 / 299792458.0])
    spectra = np.array([[2.5]])
    vis = _dft_chunk_numpy(
        uvw=uvw,
        freqs_over_c=freqs_over_c,
        l_arr=l,
        m_arr=m,
        nm1_arr=n - 1.0,
        spectra=spectra,
        is_gauss=np.array([False]),
        gauss_f_maj=np.array([0.0]),
        gauss_f_min=np.array([0.0]),
        sin_pa=np.array([0.0]),
        cos_pa=np.array([1.0]),
    )
    np.testing.assert_allclose(vis, [[2.5 + 0.0j], [2.5 + 0.0j]], atol=1e-12)


def test_dft_off_axis_point_source_phase_and_numba_parity():
    """Verify off-axis DFT complex phase exp(+2pi i (ul + vm + w(n-1)) nu/c) and Numba parity."""
    from skymodel_predict import _DFT_NUMBA_KERNEL

    ra0 = math.radians(180.0)
    dec0 = math.radians(-20.0)
    ra_src = math.radians(180.5)
    dec_src = math.radians(-19.6)
    l, m, n = _compute_lmn(np.array([ra_src]), np.array([dec_src]), ra0, dec0)
    nm1 = n - 1.0

    uvw = np.array([[150.0, -230.0, 75.0], [-400.0, 310.0, -120.0]], dtype=np.float64)
    freqs_hz = np.array([800e6, 950e6, 1088e6], dtype=np.float64)
    freqs_over_c = freqs_hz / 299792458.0
    spectra = np.array([[1.8, 1.5, 1.3]], dtype=np.float64)
    is_gauss = np.array([False])
    zeros = np.array([0.0], dtype=np.float64)
    ones = np.array([1.0], dtype=np.float64)

    vis_np = _dft_chunk_numpy(
        uvw=uvw,
        freqs_over_c=freqs_over_c,
        l_arr=l,
        m_arr=m,
        nm1_arr=nm1,
        spectra=spectra,
        is_gauss=is_gauss,
        gauss_f_maj=zeros,
        gauss_f_min=zeros,
        sin_pa=zeros,
        cos_pa=ones,
    )

    delay = uvw[:, 0:1] * l[0] + uvw[:, 1:2] * m[0] + uvw[:, 2:3] * nm1[0]
    expected = spectra * np.exp(1j * 2.0 * np.pi * delay * freqs_over_c[np.newaxis, :])
    assert np.max(np.abs(expected.imag)) > 0.1
    np.testing.assert_allclose(vis_np, expected, rtol=1e-12, atol=1e-12)

    if _DFT_NUMBA_KERNEL is not None:
        vis_nb = np.empty_like(vis_np)
        _DFT_NUMBA_KERNEL(
            uvw, freqs_over_c, l, m, nm1, spectra, is_gauss, zeros, zeros, zeros, ones, vis_nb
        )
        np.testing.assert_allclose(vis_nb, expected, rtol=1e-12, atol=1e-12)


def test_g0_discovered_before_g1_in_continuum_caltables(tmp_path):
    parent = tmp_path / "continuum_visibilities"
    caldir = parent / "caltables"
    caldir.mkdir(parents=True)
    for name in [
        "scienceData.SB82436.beam00_selfcal2_p.sol2_300s.G2",
        "scienceData.SB82436.beam00_selfcal0_skymodel_p.sol0_60s.G0",
        "scienceData.SB82436.beam00_selfcal1_p.sol1_480s.G1",
    ]:
        (caldir / name).mkdir()

    tables, _ = discover_continuum_caltables(str(caldir), beam=0)
    assert [parse_g_index(p) for p in tables] == [0, 1, 2]


def test_load_prefiltered_fits_table_subset_and_ra_wrap(tmp_path, monkeypatch):
    from types import SimpleNamespace
    import astropy.units as u
    from astropy.coordinates import SkyCoord
    from astropy.table import Table
    import flint.ms as fms

    cat = Table(
        {
            "RA": [359.5, 0.4, 180.0, 359.8],
            "DEC": [-20.0, -20.5, -20.0, 10.0],
            "Total_flux": [0.5, 1.2, 5.0, 2.0],
            "Gaussian_ID": ["S_WEST", "S_EAST", "S_OPP", "S_NORTH"],
            "DC_Maj": [0.002, 0.0, 0.001, 0.0],
            "DC_Min": [0.001, 0.0, 0.001, 0.0],
            "DC_PA": [30.0, 0.0, 10.0, 0.0],
            "Unused_Col": [1, 2, 3, 4],
        }
    )
    fits_path = tmp_path / "mini_racs.fits"
    cat.write(fits_path, format="fits")

    monkeypatch.setattr(
        fms, "get_phase_dir_from_ms", lambda ms: SkyCoord(0.0 * u.deg, -20.0 * u.deg)
    )
    monkeypatch.setattr(
        fms, "get_freqs_from_ms", lambda ms: np.array([800e6, 944e6, 1088e6])
    )

    opts = SimpleNamespace(
        fwhm_scale_cutoff=1.0,
        catalogue_ra_col="RA",
        catalogue_dec_col="DEC",
        catalogue_radec_unit="deg",
        catalogue_flux_col="Total_flux",
        catalogue_name_col="Gaussian_ID",
        catalogue_maj_col="DC_Maj",
        catalogue_min_col="DC_Min",
        catalogue_pa_col="DC_PA",
        catalogue_psf_maj_col=None,
        catalogue_psf_min_col=None,
        catalogue_psf_pa_col=None,
        catalogue_alpha_col=None,
        catalogue_beta_col=None,
        catalogue_freq_col=None,
    )

    sub = _load_prefiltered_fits_table(fits_path, ms_path=tmp_path / "dummy.ms", options=opts)
    assert set(sub["Gaussian_ID"]) == {"S_WEST", "S_EAST"}
    assert "Unused_Col" not in sub.colnames
    assert len(sub) == 2


def test_ensure_model_column_added_when_absent(tmp_path):
    from casacore.tables import makearrcoldesc, maketabdesc, table

    from skymodel_predict import _ensure_model_column

    desc = maketabdesc(makearrcoldesc("DATA", 0j, ndim=2, valuetype="complex"))
    with table(str(tmp_path / "t.ms"), desc, nrow=3, ack=False) as t:
        t.putcol("DATA", np.ones((3, 8, 1), dtype=np.complex64))
        _ensure_model_column(t, "MODEL_DATA")
        model = np.full((3, 8, 1), 2 + 1j, dtype=np.complex64)
        t.putcol("MODEL_DATA", model)
        assert np.array_equal(t.getcol("MODEL_DATA"), model)
