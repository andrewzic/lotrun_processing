#!/usr/bin/env python3
"""Build an apparent sky model from a reference catalogue via flint and predict
model visibilities into a Measurement Set's MODEL_DATA column.

Handles two compatibility issues with standard flint_skymodel / addmodel:
  1. Explicit beam-number resolution from MS filenames (e.g. ``beam05``) so
     CRACO MSs (whose FEED1 column is 0 for all beams) load the correct
     holography plane.
  2. Unmasking Astropy 7.x MaskedQuantity scalars from VOTable catalogues
     before SkyCoord string formatting.
  3. Direct analytical DFT prediction (Numba-accelerated) for single-pol CRACO
     MSs (and optionally multi-pol MSs), alongside ``addmodel`` for 4-pol MSs.
"""

from __future__ import annotations

import argparse
import math
import os
import re
import sys
from pathlib import Path
from typing import List, Optional, Tuple

import astropy.units as u
import numpy as np
from astropy.coordinates import SkyCoord

# Distinct exit code when no catalogue sources survive the cuts.
EXIT_NO_SOURCES = 42

_BEAM_RE = re.compile(r"beam(\d+)", re.IGNORECASE)
_C_M_S = 299792458.0


def parse_beam_number(ms_path: Path, explicit_beam: Optional[int] = None) -> int:
    """Resolve ASKAP beam index from explicit CLI value or MS filename."""
    if explicit_beam is not None:
        return int(explicit_beam)
    match = _BEAM_RE.search(ms_path.name)
    if match:
        return int(match.group(1))
    from flint.ms import get_beam_from_ms

    return int(get_beam_from_ms(ms=ms_path))


def _unmask_value(val):
    """Strip Astropy Masked wrapper from scalar quantities if present."""
    if hasattr(val, "unmasked"):
        return val.unmasked
    return val


def _load_prefiltered_fits_table(catalogue_path: Path, ms_path: Path, options):
    """Memmap-load only the required columns within a generous sky box around the MS.

    Avoids loading all 60+ columns of multi-million-row all-sky FITS tables (such
    as RACS-low3_flint_components.fits) into memory per Slurm beam task while
    returning a strict superset of flint's exact spherical cone selection.
    """
    from astropy.io import fits
    from astropy.table import Table
    from flint.ms import get_freqs_from_ms, get_phase_dir_from_ms
    from flint.sky_model import generate_gaussian_pb

    direction = get_phase_dir_from_ms(ms=ms_path)
    freqs = get_freqs_from_ms(ms=ms_path) * u.Hz
    pb = generate_gaussian_pb(freqs=freqs, aperture=12.0 * u.m, offset=0 * u.rad)
    radial_deg = float((options.fwhm_scale_cutoff * pb.fwhms[0]).to(u.deg).value) + 0.25

    ra0_deg = float(direction.ra.deg) % 360.0
    dec0_deg = float(direction.dec.deg)

    ra_col = options.catalogue_ra_col
    dec_col = options.catalogue_dec_col
    radec_unit = u.Unit(options.catalogue_radec_unit)
    to_deg = float((1.0 * radec_unit).to(u.deg).value)

    needed_cols = []
    for col in (
        ra_col,
        dec_col,
        options.catalogue_flux_col,
        options.catalogue_name_col,
        options.catalogue_maj_col,
        options.catalogue_min_col,
        options.catalogue_pa_col,
        options.catalogue_psf_maj_col,
        options.catalogue_psf_min_col,
        options.catalogue_psf_pa_col,
        options.catalogue_alpha_col,
        options.catalogue_beta_col,
        options.catalogue_freq_col,
    ):
        if col and col not in needed_cols:
            needed_cols.append(col)

    with fits.open(catalogue_path, memmap=True) as hdul:
        table_hdu = None
        for hdu in hdul[1:]:
            if hasattr(hdu, "columns") and hdu.columns is not None:
                table_hdu = hdu
                break
        if table_hdu is None:
            raise ValueError(f"No binary table HDU found in {catalogue_path}")

        available = set(table_hdu.columns.names)
        missing = [c for c in needed_cols if c not in available]
        if missing:
            raise KeyError(
                f"Columns {missing} not found in {catalogue_path} (available: {sorted(available)})"
            )

        data = table_hdu.data
        dec_deg = np.asarray(data[dec_col], dtype=np.float64) * to_deg
        mask = np.isfinite(dec_deg) & (np.abs(dec_deg - dec0_deg) <= radial_deg)

        # Apply an RA wrap-around box cut away from the celestial poles
        if abs(dec0_deg) + radial_deg < 85.0:
            cos_dec = math.cos(math.radians(max(abs(dec0_deg - radial_deg), abs(dec0_deg + radial_deg))))
            dra_max = min(180.0, radial_deg / max(cos_dec, 1e-3) + 0.1)
            ra_deg = np.asarray(data[ra_col], dtype=np.float64) * to_deg
            dra = np.abs(((ra_deg - ra0_deg + 180.0) % 360.0) - 180.0)
            mask &= np.isfinite(ra_deg) & (dra <= dra_max)

        idx = np.flatnonzero(mask)
        sub_cols = {}
        for col in needed_cols:
            arr = np.asarray(data[col][idx])
            if arr.dtype.kind == "S":
                arr = np.char.decode(arr, "utf-8", errors="replace")
            sub_cols[col] = arr

    return Table(sub_cols)


def build_sky_model(
    ms_path: Path,
    options,
    holofile: Optional[Path] = None,
    explicit_beam: Optional[int] = None,
) -> Optional[Path]:
    """Run flint.sky_model.create_sky_model with safe beam lookup and VOTable unmasking.

    Returns the path to the generated ``.calibrate.txt`` file, or ``None`` if no
    sources survived the flux and radial cuts.
    """
    import flint.sky_model as fsm

    beam_num = parse_beam_number(ms_path, explicit_beam=explicit_beam)

    orig_get_beam = fsm.get_beam_number
    orig_make_cal = fsm.make_calibrate_model
    orig_table_read = fsm.Table.read

    cat_path = options.catalogue_path
    use_fits_prefilter = (
        cat_path is not None
        and cat_path.suffix.lower() in (".fits", ".fit")
        and options.catalogue_ra_col is not None
        and options.catalogue_dec_col is not None
        and options.catalogue_flux_col is not None
    )

    def _get_beam_override(ms_path: Path) -> int:
        return beam_num

    def _make_calibrate_unmasked(out_path: Path, sources, phase_centre=None):
        clean_sources = []
        for row, cpl in sources:
            clean_row = {col: _unmask_value(row[col]) for col in row.colnames}
            clean_sources.append((clean_row, cpl))
        return orig_make_cal(
            out_path=out_path,
            sources=clean_sources,
            phase_centre=phase_centre,
        )

    def _table_read_prefilter(path, *args, **kwargs):
        if use_fits_prefilter and Path(path) == cat_path:
            return _load_prefiltered_fits_table(cat_path, ms_path, options)
        return orig_table_read(path, *args, **kwargs)

    fsm.get_beam_number = _get_beam_override
    fsm.make_calibrate_model = _make_calibrate_unmasked
    if use_fits_prefilter:
        fsm.Table.read = _table_read_prefilter
    try:
        sky_model = fsm.create_sky_model(
            ms_path=ms_path,
            sky_model_options=options,
            holofile=holofile,
        )
    finally:
        fsm.get_beam_number = orig_get_beam
        fsm.make_calibrate_model = orig_make_cal
        fsm.Table.read = orig_table_read

    if sky_model is None or sky_model.calibrate_model is None:
        return None
    return Path(sky_model.calibrate_model)


def _parse_bbs_ra_rad(ra_str: str) -> float:
    """Parse BBS RA string (HH:MM:SS.SSS) to radians."""
    parts = ra_str.strip().split(":")
    h, m, s = float(parts[0]), float(parts[1]), float(parts[2])
    deg = 15.0 * (h + m / 60.0 + s / 3600.0)
    return math.radians(deg)


def _parse_bbs_dec_rad(dec_str: str) -> float:
    """Parse BBS Dec string ([+-]DD.MM.SS.SSS or [+-]DD:MM:SS.SSS) to radians."""
    s = dec_str.strip()
    sign = -1.0 if s.startswith("-") else 1.0
    if s[0] in "+-":
        s = s[1:]
    if ":" in s:
        parts = s.split(":")
    else:
        parts = s.split(".", 2)
    d, m, sec = float(parts[0]), float(parts[1]), float(parts[2])
    deg = sign * (d + m / 60.0 + sec / 3600.0)
    return math.radians(deg)


def parse_bbs_calibrate_model(model_path: Path) -> dict:
    """Parse a flint/WSClean BBS-format ``.calibrate.txt`` sky model into arrays."""
    default_ref_freq = None
    ra_list: List[float] = []
    dec_list: List[float] = []
    flux_list: List[float] = []
    ref_freq_list: List[float] = []
    log_si_list: List[bool] = []
    si_coeffs_list: List[List[float]] = []
    is_gauss_list: List[bool] = []
    maj_rad_list: List[float] = []
    min_rad_list: List[float] = []
    pa_rad_list: List[float] = []

    with open(model_path, "r") as fh:
        for raw_line in fh:
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if line.lower().startswith("format"):
                m = re.search(r"ReferenceFrequency\s*=\s*['\"]?([^,'\"\s]+)['\"]?", line)
                if m:
                    default_ref_freq = float(m.group(1))
                continue

            # Split CSV while preserving bracketed SpectralIndex=[a,b,...]
            fields: List[str] = []
            buf: List[str] = []
            depth = 0
            for ch in line:
                if ch == "[":
                    depth += 1
                    buf.append(ch)
                elif ch == "]":
                    depth -= 1
                    buf.append(ch)
                elif ch == "," and depth == 0:
                    fields.append("".join(buf).strip())
                    buf = []
                else:
                    buf.append(ch)
            fields.append("".join(buf).strip())

            if len(fields) < 8:
                raise ValueError(f"Malformed BBS model line in {model_path}: {line}")

            comp_type = fields[1].upper()
            ra_rad = _parse_bbs_ra_rad(fields[2])
            dec_rad = _parse_bbs_dec_rad(fields[3])
            stokes_i = float(fields[4])

            si_str = fields[5].strip().strip("[]")
            coeffs = [float(x) for x in si_str.split(",") if x.strip()] if si_str else []
            log_si = fields[6].strip().lower() == "true"
            ref_freq = float(fields[7]) if fields[7] else default_ref_freq
            if ref_freq is None:
                raise ValueError(f"Missing ReferenceFrequency in {model_path}")

            is_gauss = comp_type == "GAUSSIAN"
            if is_gauss:
                maj_rad = math.radians(float(fields[8]) / 3600.0)
                min_rad = math.radians(float(fields[9]) / 3600.0)
                pa_rad = math.radians(float(fields[10]))
            else:
                maj_rad = 0.0
                min_rad = 0.0
                pa_rad = 0.0

            ra_list.append(ra_rad)
            dec_list.append(dec_rad)
            flux_list.append(stokes_i)
            ref_freq_list.append(ref_freq)
            log_si_list.append(log_si)
            si_coeffs_list.append(coeffs)
            is_gauss_list.append(is_gauss)
            maj_rad_list.append(maj_rad)
            min_rad_list.append(min_rad)
            pa_rad_list.append(pa_rad)

    n_src = len(ra_list)
    max_order = max((len(c) for c in si_coeffs_list), default=0)
    si_coeffs = np.zeros((n_src, max(max_order, 1)), dtype=np.float64)
    for i, c in enumerate(si_coeffs_list):
        for j, val in enumerate(c):
            si_coeffs[i, j] = val

    return {
        "ra_rad": np.asarray(ra_list, dtype=np.float64),
        "dec_rad": np.asarray(dec_list, dtype=np.float64),
        "flux_jy": np.asarray(flux_list, dtype=np.float64),
        "ref_freq_hz": np.asarray(ref_freq_list, dtype=np.float64),
        "log_si": np.asarray(log_si_list, dtype=np.bool_),
        "si_coeffs": si_coeffs,
        "is_gauss": np.asarray(is_gauss_list, dtype=np.bool_),
        "maj_rad": np.asarray(maj_rad_list, dtype=np.float64),
        "min_rad": np.asarray(min_rad_list, dtype=np.float64),
        "pa_rad": np.asarray(pa_rad_list, dtype=np.float64),
    }


def evaluate_component_spectra(model: dict, freqs_hz: np.ndarray) -> np.ndarray:
    """Evaluate Stokes I flux density S(src, chan) in Jy for all BBS components."""
    n_src = len(model["flux_jy"])
    n_chan = len(freqs_hz)
    spectra = np.empty((n_src, n_chan), dtype=np.float64)
    si_coeffs = model["si_coeffs"]
    n_terms = si_coeffs.shape[1]

    for s in range(n_src):
        s0 = model["flux_jy"][s]
        nu0 = model["ref_freq_hz"][s]
        if model["log_si"][s]:
            # flint fits S = S0 * x**alpha * exp(beta * ln(x)**2), x = nu / nu0, and
            # writes alpha, beta unconverted, so evaluate with natural logs:
            # ln(S) = ln(S0) + sum_k c_k * ln(x)^(k+1)
            log_ratio = np.log(freqs_hz / nu0)
            exponent = np.zeros(n_chan, dtype=np.float64)
            power = log_ratio
            for k in range(n_terms):
                c_k = si_coeffs[s, k]
                if c_k != 0.0:
                    exponent += c_k * power
                if k + 1 < n_terms:
                    power = power * log_ratio
            spectra[s] = s0 * np.exp(exponent)
        else:
            delta = freqs_hz / nu0 - 1.0
            val = np.full(n_chan, s0, dtype=np.float64)
            power = delta
            for k in range(n_terms):
                c_k = si_coeffs[s, k]
                if c_k != 0.0:
                    val += c_k * power
                if k + 1 < n_terms:
                    power = power * delta
            spectra[s] = val

    return spectra


def _compute_lmn(
    ra_rad: np.ndarray, dec_rad: np.ndarray, ra0_rad: float, dec0_rad: float
) -> Tuple[np.ndarray, np.ndarray, np.ndarray]:
    """Compute orthographic direction cosines (l, m, n) relative to (ra0, dec0)."""
    dra = ra_rad - ra0_rad
    cos_dec = np.cos(dec_rad)
    sin_dec = np.sin(dec_rad)
    cos_dec0 = math.cos(dec0_rad)
    sin_dec0 = math.sin(dec0_rad)

    l = cos_dec * np.sin(dra)
    m = sin_dec * cos_dec0 - cos_dec * sin_dec0 * np.cos(dra)
    n = np.sqrt(np.maximum(0.0, 1.0 - l * l - m * m))
    return l, m, n


def _make_dft_kernel():
    """Return a Numba-compiled direct DFT visibility kernel (or NumPy fallback)."""
    try:
        from numba import njit, prange
    except ImportError:
        return None

    @njit(parallel=True, fastmath=False)
    def _dft_chunk_numba(
        uvw: np.ndarray,
        freqs_over_c: np.ndarray,
        l_arr: np.ndarray,
        m_arr: np.ndarray,
        nm1_arr: np.ndarray,
        spectra: np.ndarray,
        is_gauss: np.ndarray,
        gauss_f_maj: np.ndarray,
        gauss_f_min: np.ndarray,
        sin_pa: np.ndarray,
        cos_pa: np.ndarray,
        out_vis: np.ndarray,
    ) -> None:
        n_rows = uvw.shape[0]
        n_chan = freqs_over_c.shape[0]
        n_src = l_arr.shape[0]
        two_pi = 2.0 * math.pi

        for r in prange(n_rows):
            u_m = uvw[r, 0]
            v_m = uvw[r, 1]
            w_m = uvw[r, 2]
            for c in range(n_chan):
                inv_lam = freqs_over_c[c]
                re_sum = 0.0
                im_sum = 0.0
                for s in range(n_src):
                    amp = spectra[s, c]
                    if is_gauss[s]:
                        u_lam = u_m * inv_lam
                        v_lam = v_m * inv_lam
                        u_rot = u_lam * sin_pa[s] + v_lam * cos_pa[s]
                        v_rot = u_lam * cos_pa[s] - v_lam * sin_pa[s]
                        arg = -(
                            (u_rot * gauss_f_maj[s]) ** 2
                            + (v_rot * gauss_f_min[s]) ** 2
                        )
                        amp *= math.exp(arg)
                    phase = two_pi * inv_lam * (
                        u_m * l_arr[s] + v_m * m_arr[s] + w_m * nm1_arr[s]
                    )
                    re_sum += amp * math.cos(phase)
                    im_sum += amp * math.sin(phase)
                out_vis[r, c] = complex(re_sum, im_sum)

    return _dft_chunk_numba


_DFT_NUMBA_KERNEL = _make_dft_kernel()


def _dft_chunk_numpy(
    uvw: np.ndarray,
    freqs_over_c: np.ndarray,
    l_arr: np.ndarray,
    m_arr: np.ndarray,
    nm1_arr: np.ndarray,
    spectra: np.ndarray,
    is_gauss: np.ndarray,
    gauss_f_maj: np.ndarray,
    gauss_f_min: np.ndarray,
    sin_pa: np.ndarray,
    cos_pa: np.ndarray,
) -> np.ndarray:
    """Pure-NumPy direct DFT fallback."""
    n_rows = uvw.shape[0]
    n_chan = freqs_over_c.shape[0]
    out = np.zeros((n_rows, n_chan), dtype=np.complex128)
    u_m = uvw[:, 0:1]
    v_m = uvw[:, 1:2]
    w_m = uvw[:, 2:3]
    inv_lam = freqs_over_c[np.newaxis, :]

    for s in range(len(l_arr)):
        delay = u_m * l_arr[s] + v_m * m_arr[s] + w_m * nm1_arr[s]
        phase = 2.0 * np.pi * delay * inv_lam
        amp = spectra[s][np.newaxis, :]
        if is_gauss[s]:
            u_lam = u_m * inv_lam
            v_lam = v_m * inv_lam
            u_rot = u_lam * sin_pa[s] + v_lam * cos_pa[s]
            v_rot = u_lam * cos_pa[s] - v_lam * sin_pa[s]
            amp = amp * np.exp(
                -((u_rot * gauss_f_maj[s]) ** 2 + (v_rot * gauss_f_min[s]) ** 2)
            )
        out += amp * (np.cos(phase) + 1j * np.sin(phase))
    return out


def _ensure_model_column(ms_table, output_column: str) -> None:
    """Create ``output_column`` matching DATA's column description if absent."""
    if output_column in ms_table.colnames():
        return
    from casacore.tables import makecoldesc, maketabdesc

    # makecoldesc() wraps the description as {"name", "desc"}, so the data
    # manager settings must go into the description before wrapping it.
    data_desc = dict(ms_table.getcoldesc("DATA"))
    data_desc["dataManagerGroup"] = output_column
    data_desc["dataManagerType"] = "TiledShapeStMan"
    data_desc["comment"] = "Model visibilities"
    dminfo = {
        "TYPE": "TiledShapeStMan",
        "SPEC": {"DEFAULTTILESHAPE": [4, 32, 128]},
        "NAME": output_column,
    }
    ms_table.addcols(maketabdesc(makecoldesc(output_column, data_desc)), dminfo)


def predict_bbs_dft(
    ms_path: Path,
    model_path: Path,
    output_column: str = "MODEL_DATA",
    row_chunk: int = 20000,
) -> None:
    """Predict a BBS ``.calibrate.txt`` sky model into ``output_column`` via direct DFT.

    Supports 1-pol (Stokes I / XX), 2-pol (XX, YY), and 4-pol (XX, XY, YX, YY) MSs.
    """
    from casacore.tables import table

    model = parse_bbs_calibrate_model(model_path)
    n_src = len(model["flux_jy"])
    if n_src == 0:
        raise ValueError(f"Sky model {model_path} contains 0 components.")

    with table(str(ms_path / "FIELD"), ack=False) as tf:
        phase_dir = tf.getcol("PHASE_DIR")[0, 0]
        ra0_rad = float(phase_dir[0])
        dec0_rad = float(phase_dir[1])

    with table(str(ms_path / "SPECTRAL_WINDOW"), ack=False) as tspw:
        if tspw.nrows() != 1:
            raise ValueError(
                f"Expected 1 spectral window in {ms_path}, found {tspw.nrows()}."
            )
        freqs_hz = np.asarray(tspw.getcol("CHAN_FREQ")[0], dtype=np.float64)

    with table(str(ms_path / "POLARIZATION"), ack=False) as tpol:
        corr_type = np.asarray(tpol.getcol("CORR_TYPE")[0], dtype=np.int32)
        n_pol = len(corr_type)

    if n_pol == 1:
        stokes_i_pols = (0,)
    elif n_pol == 2:
        stokes_i_pols = (0, 1)
    elif n_pol == 4:
        stokes_i_pols = (0, 3)
    else:
        raise ValueError(f"Unsupported polarisation count {n_pol} in {ms_path}.")

    l_arr, m_arr, n_arr = _compute_lmn(
        model["ra_rad"], model["dec_rad"], ra0_rad, dec0_rad
    )
    nm1_arr = n_arr - 1.0
    spectra = evaluate_component_spectra(model, freqs_hz)
    freqs_over_c = freqs_hz / _C_M_S

    # FWHM -> Fourier Gaussian factor: exp(-(pi^2 / (4 ln 2)) * (u_rot * fwhm)^2)
    fwhm_scale = math.pi / (2.0 * math.sqrt(math.log(2.0)))
    gauss_f_maj = model["maj_rad"] * fwhm_scale
    gauss_f_min = model["min_rad"] * fwhm_scale
    sin_pa = np.sin(model["pa_rad"])
    cos_pa = np.cos(model["pa_rad"])

    with table(str(ms_path), readonly=False, ack=False) as ms:
        _ensure_model_column(ms, output_column)
        n_rows = ms.nrows()
        n_chan = len(freqs_hz)

        for start in range(0, n_rows, row_chunk):
            count = min(row_chunk, n_rows - start)
            uvw = np.asarray(ms.getcol("UVW", startrow=start, nrow=count), dtype=np.float64)

            if _DFT_NUMBA_KERNEL is not None:
                vis_i = np.empty((count, n_chan), dtype=np.complex128)
                _DFT_NUMBA_KERNEL(
                    uvw,
                    freqs_over_c,
                    l_arr,
                    m_arr,
                    nm1_arr,
                    spectra,
                    model["is_gauss"],
                    gauss_f_maj,
                    gauss_f_min,
                    sin_pa,
                    cos_pa,
                    vis_i,
                )
            else:
                vis_i = _dft_chunk_numpy(
                    uvw,
                    freqs_over_c,
                    l_arr,
                    m_arr,
                    nm1_arr,
                    spectra,
                    model["is_gauss"],
                    gauss_f_maj,
                    gauss_f_min,
                    sin_pa,
                    cos_pa,
                )

            out_block = np.zeros((count, n_chan, n_pol), dtype=np.complex64)
            vis_i_c64 = vis_i.astype(np.complex64, copy=False)
            for p_idx in stokes_i_pols:
                out_block[:, :, p_idx] = vis_i_c64

            ms.putcol(output_column, out_block, startrow=start, nrow=count)


def _get_ms_npol(ms_path: Path) -> int:
    from casacore.tables import table

    with table(str(ms_path / "POLARIZATION"), ack=False) as tpol:
        return len(tpol.getcol("CORR_TYPE")[0])


def predict_model(
    ms_path: Path,
    model_path: Path,
    predict_mode: str = "auto",
    calibrate_sif: Optional[Path] = None,
    output_column: str = "MODEL_DATA",
    row_chunk: int = 20000,
) -> str:
    """Predict ``model_path`` into ``ms_path`` using addmodel or direct DFT."""
    n_pol = _get_ms_npol(ms_path)

    use_addmodel = False
    if predict_mode == "addmodel":
        if n_pol != 4:
            raise ValueError(
                f"addmodel requires a 4-polarisation MS, but {ms_path} has {n_pol} polarisation(s). "
                "Use --predict-mode dft or auto."
            )
        if calibrate_sif is None or not calibrate_sif.exists():
            raise FileNotFoundError(
                f"addmodel requires an existing calibrate container; got {calibrate_sif}"
            )
        use_addmodel = True
    elif predict_mode == "auto":
        use_addmodel = (
            n_pol == 4 and calibrate_sif is not None and calibrate_sif.exists()
        )
    elif predict_mode != "dft":
        raise ValueError(f"Unsupported predict_mode: {predict_mode}")

    if use_addmodel:
        from flint.predict.addmodel import AddModelOptions, add_model

        add_model(
            add_model_options=AddModelOptions(
                model_path=model_path,
                ms_path=ms_path,
                mode="a",
                datacolumn=output_column,
            ),
            container=calibrate_sif,
            remove_datacolumn=True,
        )
        return "addmodel"

    predict_bbs_dft(
        ms_path=ms_path,
        model_path=model_path,
        output_column=output_column,
        row_chunk=row_chunk,
    )
    return "dft"


def _str_to_bool(val: str) -> bool:
    v = val.strip().lower()
    if v in ("1", "true", "yes", "y"):
        return True
    if v in ("0", "false", "no", "n"):
        return False
    raise argparse.ArgumentTypeError(f"Invalid boolean value: '{val}'")


def parse_args(argv: Optional[List[str]] = None) -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Build a flint reference sky model and predict it into MODEL_DATA."
    )
    p.add_argument("--ms", required=True, type=Path, help="Input Measurement Set path.")
    p.add_argument(
        "--beam",
        type=int,
        default=None,
        help="Explicit ASKAP beam number (default: parsed from MS filename).",
    )
    p.add_argument("--holofile", type=Path, default=None, help="ASKAP holography cube FITS.")
    p.add_argument(
        "--holography-taper",
        type=_str_to_bool,
        default=True,
        help="Extend holography response with Gaussian taper past cube edge (default: true).",
    )
    p.add_argument(
        "--rotate-pa-to-phase-centre",
        type=_str_to_bool,
        default=True,
        help="Measure Gaussian PAs from north at phase centre (default: true).",
    )

    # Named flint catalogue options
    p.add_argument("--reference-catalogue-directory", type=Path, default=Path("."))
    p.add_argument("--reference-name", type=str, default=None)

    # User-supplied catalogue options (e.g. RACS-low 3)
    p.add_argument("--catalogue-path", type=Path, default=None)
    p.add_argument("--catalogue-freq", type=float, default=None)
    p.add_argument("--catalogue-freq-col", type=str, default=None)
    p.add_argument("--catalogue-freq-unit", type=str, default="Hz")
    p.add_argument("--catalogue-ra-col", type=str, default=None)
    p.add_argument("--catalogue-dec-col", type=str, default=None)
    p.add_argument("--catalogue-radec-unit", type=str, default="deg")
    p.add_argument("--catalogue-flux-col", type=str, default=None)
    p.add_argument("--catalogue-flux-unit", type=str, default="Jy")
    p.add_argument("--catalogue-name-col", type=str, default=None)
    p.add_argument("--catalogue-maj-col", type=str, default=None)
    p.add_argument("--catalogue-min-col", type=str, default=None)
    p.add_argument("--catalogue-pa-col", type=str, default=None)
    p.add_argument("--catalogue-shape-unit", type=str, default="arcsec")
    p.add_argument("--catalogue-sizes-deconvolved", type=_str_to_bool, default=None)
    p.add_argument("--catalogue-psf-maj-col", type=str, default=None)
    p.add_argument("--catalogue-psf-min-col", type=str, default=None)
    p.add_argument("--catalogue-psf-pa-col", type=str, default=None)
    p.add_argument("--catalogue-alpha-col", type=str, default=None)
    p.add_argument("--catalogue-beta-col", type=str, default=None)

    # Selection / SED defaults
    p.add_argument("--assumed-alpha", type=float, default=-0.83)
    p.add_argument("--assumed-beta", type=float, default=0.0)
    p.add_argument("--flux-cutoff", type=float, default=0.02)
    p.add_argument("--fwhm-scale-cutoff", type=float, default=1.0)
    p.add_argument("--write-ds9-region", type=_str_to_bool, default=False)

    # Prediction options
    p.add_argument(
        "--predict-mode",
        choices=("auto", "addmodel", "dft"),
        default="auto",
        help="Prediction backend: auto (addmodel for 4-pol, dft otherwise), addmodel, or dft.",
    )
    p.add_argument(
        "--calibrate-sif",
        type=Path,
        default=None,
        help="Path to flint-containers_calibrate.sif (used when predict-mode uses addmodel).",
    )
    p.add_argument("--output-column", type=str, default="MODEL_DATA")
    p.add_argument("--row-chunk", type=int, default=20000)
    p.add_argument("--skip-predict", action="store_true")
    return p.parse_args(argv)


def main(argv: Optional[List[str]] = None) -> int:
    import logging
    from flint.logging import logger
    from flint.sky_model import SkyModelOptions

    logger.setLevel(logging.INFO)
    args = parse_args(argv)

    if not args.ms.exists():
        raise FileNotFoundError(f"Measurement Set does not exist: {args.ms}")

    if args.catalogue_path is not None and not args.catalogue_path.exists():
        raise FileNotFoundError(f"Reference catalogue does not exist: {args.catalogue_path}")

    if args.holofile is not None and not args.holofile.exists():
        raise FileNotFoundError(f"Holography cube does not exist: {args.holofile}")

    opts_kwargs = dict(
        reference_catalogue_directory=args.reference_catalogue_directory,
        reference_name=args.reference_name,
        assumed_alpha=args.assumed_alpha,
        assumed_beta=args.assumed_beta,
        flux_cutoff=args.flux_cutoff,
        fwhm_scale_cutoff=args.fwhm_scale_cutoff,
        write_hyperdrive_model=False,
        write_calibrate_model=True,
        write_ds9_region=args.write_ds9_region,
        holography_taper=args.holography_taper,
        rotate_pa_to_phase_centre=args.rotate_pa_to_phase_centre,
        catalogue_path=args.catalogue_path,
        catalogue_freq=args.catalogue_freq,
        catalogue_freq_col=args.catalogue_freq_col,
        catalogue_freq_unit=args.catalogue_freq_unit,
        catalogue_ra_col=args.catalogue_ra_col,
        catalogue_dec_col=args.catalogue_dec_col,
        catalogue_radec_unit=args.catalogue_radec_unit,
        catalogue_flux_col=args.catalogue_flux_col,
        catalogue_flux_unit=args.catalogue_flux_unit,
        catalogue_name_col=args.catalogue_name_col,
        catalogue_maj_col=args.catalogue_maj_col,
        catalogue_min_col=args.catalogue_min_col,
        catalogue_pa_col=args.catalogue_pa_col,
        catalogue_shape_unit=args.catalogue_shape_unit,
        catalogue_sizes_deconvolved=args.catalogue_sizes_deconvolved,
        catalogue_psf_maj_col=args.catalogue_psf_maj_col,
        catalogue_psf_min_col=args.catalogue_psf_min_col,
        catalogue_psf_pa_col=args.catalogue_psf_pa_col,
        catalogue_alpha_col=args.catalogue_alpha_col,
        catalogue_beta_col=args.catalogue_beta_col,
    )
    sky_opts = SkyModelOptions(**opts_kwargs)

    model_path = build_sky_model(
        ms_path=args.ms,
        options=sky_opts,
        holofile=args.holofile,
        explicit_beam=args.beam,
    )
    if model_path is None or not model_path.exists():
        print(
            f"WARN: No reference catalogue sources survived cuts for {args.ms}.",
            file=sys.stderr,
        )
        return EXIT_NO_SOURCES

    print(f"Sky model written to: {model_path}")
    if not args.skip_predict:
        backend = predict_model(
            ms_path=args.ms,
            model_path=model_path,
            predict_mode=args.predict_mode,
            calibrate_sif=args.calibrate_sif,
            output_column=args.output_column,
            row_chunk=args.row_chunk,
        )
        print(
            f"Predicted sky model into {args.ms} ({args.output_column}) using backend='{backend}'."
        )

    return 0


if __name__ == "__main__":
    sys.exit(main())
