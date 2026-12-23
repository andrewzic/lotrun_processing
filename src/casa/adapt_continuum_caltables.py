#!/usr/bin/env python3
"""
Adapt ASKAP continuum dual-polarisation self-calibration tables for application
to single-polarisation (Stokes I labelled as XX) CRACO Measurement Sets.

Supports two upstream continuum self-calibration table formats:
  1. ASKAPsoft casacore tables (``CalibrationTables/<field>/calparameters.selfcal.*beamXX*.tab``)
     containing ``TIME`` (MJD days), ``GAIN`` ``(ntime, nbeam, nant, npol)``, and
     ``GAIN_VALID`` flags.
  2. CASA gaincal tables (``continuum_visibilities/caltables/*beamXX*.G*``).

Operations performed per source caltable (without modifying the originals):
  1. Polarisation reduction: combines phase-aligned (g_X, g_Y) solutions into a
     scalar Stokes-I gain g_I = 0.5 * (g_X + g_Y) in pol 0 (XX), with explicit
     flag propagation and pol 1 flagged to match CRACO single-pol G tables.
  2. Antenna remapping: matches antennas between the source caltable and target
     CRACO MS by canonical ASKAP antenna name / station, verifying ECEF
     positions within tolerance when available, and writes the target MS
     ANTENNA subtable.
  3. Spectral-window mapping: consolidates multi-SPW CASA G Jones tables into a
     single-SPW multi-channel B Jones table, or converts broadband ASKAPsoft
     selfcal tables directly into a 1-SPW, 1-channel CASA G Jones table.
"""

from __future__ import annotations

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

import argparse
import glob
import os
import re
import shutil
import sys
from typing import Dict, List, Optional, Sequence, Tuple

import numpy as np

from ms_tools import (
    ensure_casa_applycal,
    find_ms_files,
    remove_ms_safely,
    validate_and_clean_ms,
)


_G_EXT_RE = re.compile(r"\.G(\d+)$")
_AK_NAME_RE = re.compile(r"^ak0*(\d+)$", re.IGNORECASE)
_SECONDS_PER_DAY = 86400.0


def parse_g_index(path: str) -> Optional[int]:
    """Return integer N from a caltable ending in '.G<N>', or None."""
    m = _G_EXT_RE.search(os.path.basename(path.rstrip("/")))
    return int(m.group(1)) if m else None


def is_askapsoft_selfcal_path(path: str) -> bool:
    """Return True if path basename matches an ASKAPsoft selfcal .tab table."""
    base = os.path.basename(path.rstrip("/"))
    return base.startswith("calparameters.selfcal.") and base.endswith(".tab")


def discover_continuum_caltables(
    source_cal_dir: str,
    beam: int,
) -> Tuple[List[str], Optional[str]]:
    """
    Discover continuum selfcal tables for a beam.

    Searches ``source_cal_dir`` for:
      1. CASA gaincal tables matching ``*beam{beam:02d}*.G*``, sorted numerically
         by G index.
      2. ASKAPsoft selfcal tables matching ``calparameters.selfcal.*beam{beam:02d}*.tab``
         directly in ``source_cal_dir`` or one level below (``<field>/``).

    Also checks the parent directory of ``source_cal_dir`` for a
    ``beam{beam:02d}_selfcal_failed.flag`` file.

    Returns:
        (sorted_caltables, failed_flag_path_or_None)
    """
    if not os.path.isdir(source_cal_dir):
        raise FileNotFoundError(
            f"Continuum caltable directory does not exist: {source_cal_dir}"
        )

    parent_dir = os.path.dirname(os.path.abspath(source_cal_dir))
    flag_path = os.path.join(parent_dir, f"beam{beam:02d}_selfcal_failed.flag")
    failed_flag = flag_path if os.path.isfile(flag_path) else None

    # 1. CASA gaincal tables (*beamXX*.G<N>)
    g_pattern = os.path.join(source_cal_dir, f"*beam{beam:02d}*.G*")
    indexed: List[Tuple[int, str]] = []
    for path in glob.glob(g_pattern):
        if not os.path.isdir(path):
            continue
        idx = parse_g_index(path)
        if idx is not None:
            indexed.append((idx, path))

    if indexed:
        indexed.sort(key=lambda pair: (pair[0], pair[1]))
        return [p for _, p in indexed], failed_flag

    # 2. ASKAPsoft selfcal tables (directly or under <field>/ subdirectory)
    tab_patterns = [
        os.path.join(source_cal_dir, f"calparameters.selfcal.*beam{beam:02d}*.tab"),
        os.path.join(source_cal_dir, "*", f"calparameters.selfcal.*beam{beam:02d}*.tab"),
    ]
    tab_matches: List[str] = []
    seen = set()
    for pat in tab_patterns:
        for path in sorted(glob.glob(pat)):
            if os.path.isdir(path) and path not in seen:
                seen.add(path)
                tab_matches.append(path)

    return tab_matches, failed_flag


def resolve_source_cal_dir(
    data_root: str,
    sbid: str,
    source_cal_dir: str,
    beam: int,
) -> str:
    """
    Resolve ``source_cal_dir`` relative to ``<data_root>/<sbid>``.

    When ``source_cal_dir`` is ``'auto'``, prefers ``CalibrationTables`` if it
    contains ASKAPsoft selfcal tables for ``beam`` (directly or under
    ``<field>/``), otherwise falls back to ``continuum_visibilities/caltables``.
    """
    if source_cal_dir.strip().lower() == "auto":
        candidates = [
            os.path.join(data_root, sbid, "CalibrationTables"),
            os.path.join(data_root, sbid, "continuum_visibilities", "caltables"),
        ]
        for cand in candidates:
            if not os.path.isdir(cand):
                continue
            tables, _ = discover_continuum_caltables(cand, beam)
            if tables:
                return cand
        for cand in candidates:
            if os.path.isdir(cand):
                return cand
        raise FileNotFoundError(
            f"Auto-discovery could not find CalibrationTables or "
            f"continuum_visibilities/caltables under {os.path.join(data_root, sbid)}"
        )

    return _resolve_dir(data_root, sbid, source_cal_dir)


def canonicalise_antenna_name(name: str, station: str = "") -> str:
    """
    Normalise ASKAP antenna identifiers to a canonical form (e.g. 'ak01').

    ASKAP continuum MSs store 'ak01'..'ak36' in NAME with STATION='ASKAP',
    whereas CRACO MSs store '1'..'36' in NAME with STATION='ak01'..'ak36'.
    """
    name_clean = str(name).strip()
    station_clean = str(station).strip()

    m_name = _AK_NAME_RE.match(name_clean)
    if m_name:
        return f"ak{int(m_name.group(1)):02d}"

    if name_clean.isdigit():
        m_stat = _AK_NAME_RE.match(station_clean)
        if m_stat:
            return f"ak{int(m_stat.group(1)):02d}"
        return f"ak{int(name_clean):02d}"

    return name_clean.lower()


def build_antenna_mapping(
    src_names: Sequence[str],
    src_stations: Sequence[str],
    src_positions: Optional[np.ndarray],
    dst_names: Sequence[str],
    dst_stations: Sequence[str],
    dst_positions: Optional[np.ndarray],
    pos_tol_m: float = 1.0,
) -> Dict[int, int]:
    """
    Build a mapping ``src_ant_id -> dst_ant_id`` using canonical antenna names.

    If ECEF positions (shape ``(n_ant, 3)``) are provided for both tables,
    validates that every matched antenna pair agrees within ``pos_tol_m`` metres.
    """
    dst_by_canon: Dict[str, int] = {}
    for dst_id, (name, station) in enumerate(zip(dst_names, dst_stations)):
        key = canonicalise_antenna_name(name, station)
        if key in dst_by_canon:
            raise ValueError(
                f"Duplicate canonical antenna name '{key}' in target MS ANTENNA table "
                f"(IDs {dst_by_canon[key]} and {dst_id})."
            )
        dst_by_canon[key] = dst_id

    mapping: Dict[int, int] = {}
    for src_id, (name, station) in enumerate(zip(src_names, src_stations)):
        key = canonicalise_antenna_name(name, station)
        if key not in dst_by_canon:
            continue
        dst_id = dst_by_canon[key]
        if src_positions is not None and dst_positions is not None:
            dist = float(np.linalg.norm(src_positions[src_id] - dst_positions[dst_id]))
            if dist > pos_tol_m:
                raise ValueError(
                    f"Antenna '{key}' (src ID {src_id} -> dst ID {dst_id}) position "
                    f"mismatch of {dist:.3f} m exceeds tolerance {pos_tol_m:.3f} m."
                )
        mapping[src_id] = dst_id

    if not mapping:
        raise ValueError(
            "No antennas matched between source caltable and target CRACO MS."
        )
    return mapping


def combine_dualpol_to_stokes_i(
    cparam: np.ndarray,
    flag: np.ndarray,
    snr: Optional[np.ndarray] = None,
    weight: Optional[np.ndarray] = None,
    xy_phase_warn_deg: float = 15.0,
) -> Tuple[np.ndarray, np.ndarray, Optional[np.ndarray], Optional[np.ndarray], dict]:
    """
    Reduce dual-polarisation ``(2, nchan, nrow)`` complex gains to Stokes-I
    single-polarisation gains in CASA 2-pol G/B Jones layout (pol 0 = Stokes I,
    pol 1 = flagged).

    For phase-aligned ASKAP dual-pol gains, the scalar Stokes-I gain is:
      - ``0.5 * (g_X + g_Y)`` when both X and Y are unflagged, finite, and non-zero.
      - ``g_X`` or ``g_Y`` when only one polarisation is valid.
      - ``1.0 + 0.0j`` with ``FLAG = True`` when neither is valid or the combined
        gain is non-finite or zero.

    Returns:
        (out_cparam, out_flag, out_snr, out_weight, diagnostics)
    """
    if cparam.ndim != 3 or flag.shape != cparam.shape:
        raise ValueError(
            f"Expected 3D CPARAM and matching FLAG; got {cparam.shape} and {flag.shape}."
        )

    npol, nchan, nrow = cparam.shape
    if npol not in (1, 2):
        raise ValueError(f"Unsupported number of polarisations in caltable: {npol}")

    if npol == 1:
        valid = (~flag[0]) & np.isfinite(cparam[0]) & (np.abs(cparam[0]) > 0)
        g_i = np.where(valid, cparam[0], 1.0 + 0.0j).astype(np.complex128)
        flag_i = ~valid
        snr_i = np.where(valid, snr[0], 0.0) if snr is not None else None
        wt_i = np.where(valid, weight[0], 0.0) if weight is not None else None
        diag = {
            "n_both_valid": 0,
            "n_only_x": int(np.sum(valid)),
            "n_only_y": 0,
            "n_flagged": int(np.sum(flag_i)),
            "xy_phase_med_deg": float("nan"),
            "xy_phase_std_deg": float("nan"),
            "xy_phase_warning": False,
        }
    else:
        gx = cparam[0]
        gy = cparam[1]
        valid_x = (~flag[0]) & np.isfinite(gx) & (np.abs(gx) > 0)
        valid_y = (~flag[1]) & np.isfinite(gy) & (np.abs(gy) > 0)

        both = valid_x & valid_y
        only_x = valid_x & ~valid_y
        only_y = ~valid_x & valid_y

        g_i = np.ones((nchan, nrow), dtype=np.complex128)
        flag_i = np.ones((nchan, nrow), dtype=bool)

        g_i[both] = 0.5 * (gx[both] + gy[both])
        flag_i[both] = False

        g_i[only_x] = gx[only_x]
        flag_i[only_x] = False

        g_i[only_y] = gy[only_y]
        flag_i[only_y] = False

        # Guard against cancellation or numerical non-finiteness
        bad_combined = (~np.isfinite(g_i)) | (np.abs(g_i) == 0)
        if np.any(bad_combined):
            g_i[bad_combined] = 1.0 + 0.0j
            flag_i[bad_combined] = True

        snr_i = None
        if snr is not None:
            snr_i = np.zeros((nchan, nrow), dtype=snr.dtype)
            snr_i[both] = 0.5 * (snr[0][both] + snr[1][both])
            snr_i[only_x] = snr[0][only_x]
            snr_i[only_y] = snr[1][only_y]
            snr_i[flag_i] = 0.0

        wt_i = None
        if weight is not None:
            wt_i = np.zeros((nchan, nrow), dtype=weight.dtype)
            wt_i[both] = 0.5 * (weight[0][both] + weight[1][both])
            wt_i[only_x] = weight[0][only_x]
            wt_i[only_y] = weight[1][only_y]
            wt_i[flag_i] = 0.0

        if np.any(both):
            dphase = np.angle(gx[both] * np.conj(gy[both]), deg=True)
            xy_med = float(np.median(dphase))
            xy_std = float(np.std(dphase))
            xy_warn = abs(xy_med) > xy_phase_warn_deg
        else:
            xy_med = float("nan")
            xy_std = float("nan")
            xy_warn = False

        diag = {
            "n_both_valid": int(np.sum(both)),
            "n_only_x": int(np.sum(only_x)),
            "n_only_y": int(np.sum(only_y)),
            "n_flagged": int(np.sum(flag_i)),
            "xy_phase_med_deg": xy_med,
            "xy_phase_std_deg": xy_std,
            "xy_phase_warning": xy_warn,
        }

    # Output in CASA 2-pol G/B Jones layout: pol 0 = Stokes I, pol 1 = flagged
    out_cparam = np.ones((2, nchan, nrow), dtype=cparam.dtype)
    out_cparam[0] = g_i
    out_flag = np.ones((2, nchan, nrow), dtype=bool)
    out_flag[0] = flag_i

    out_snr = None
    if snr is not None:
        out_snr = np.zeros((2, nchan, nrow), dtype=snr.dtype)
        out_snr[0] = snr_i

    out_weight = None
    if weight is not None:
        out_weight = np.zeros((2, nchan, nrow), dtype=weight.dtype)
        out_weight[0] = wt_i

    return out_cparam, out_flag, out_snr, out_weight, diag


def cluster_spw_timestamps(
    times: np.ndarray,
    spw_ids: np.ndarray,
) -> Tuple[np.ndarray, np.ndarray]:
    """
    Cluster per-SPW solution timestamps into common time slots.

    In multi-SPW CASA gaincal tables, each SPW's row timestamp is the weighted
    centroid of unflagged visibilities in that solution interval and may differ
    slightly across SPWs (or have missing slots due to RFI). This groups
    timestamps separated by less than half the median solution interval into
    a common slot whose representative time is the median of the cluster.

    Returns:
        (slot_times, row_slot_indices) where ``slot_times`` has shape ``(n_slots,)``
        and ``row_slot_indices`` maps each input row to its slot index ``0..n_slots-1``.
    """
    if len(times) == 0:
        return np.array([], dtype=np.float64), np.array([], dtype=np.int64)

    unique_spws = np.unique(spw_ids)
    per_spw_dts = []
    for spw in unique_spws:
        ut = np.unique(times[spw_ids == spw])
        if len(ut) > 1:
            diffs = np.diff(ut)
            pos_diffs = diffs[diffs > 0]
            if len(pos_diffs) > 0:
                per_spw_dts.append(float(np.median(pos_diffs)))

    if per_spw_dts:
        dt_tol = 0.5 * float(np.median(per_spw_dts))
    else:
        dt_tol = 0.0

    # Cluster all unique timestamps across all SPWs
    all_unique_t = np.sort(np.unique(times))
    clusters: List[List[float]] = [[float(all_unique_t[0])]]
    for t in all_unique_t[1:]:
        if dt_tol > 0.0 and (float(t) - clusters[-1][0]) < dt_tol:
            clusters[-1].append(float(t))
        else:
            clusters.append([float(t)])

    slot_times = np.array([float(np.median(c)) for c in clusters], dtype=np.float64)

    # Map every row to its nearest slot
    idx_right = np.searchsorted(slot_times, times)
    idx_right = np.clip(idx_right, 0, len(slot_times) - 1)
    idx_left = np.clip(idx_right - 1, 0, len(slot_times) - 1)
    use_left = np.abs(times - slot_times[idx_left]) <= np.abs(times - slot_times[idx_right])
    row_slot_indices = np.where(use_left, idx_left, idx_right).astype(np.int64)

    return slot_times, row_slot_indices


def _read_antenna_subtable(table_path: str) -> Tuple[List[str], List[str], np.ndarray]:
    from casatools import table

    tb = table()
    tb.open(os.path.join(table_path, "ANTENNA"))
    try:
        names = [str(x) for x in tb.getcol("NAME")]
        stations = [str(x) for x in tb.getcol("STATION")]
        positions = np.asarray(tb.getcol("POSITION"), dtype=np.float64).T  # (nant, 3)
    finally:
        tb.close()
    return names, stations, positions


def _collapse_multispw_to_single_spw(
    src_path: str,
    dst_path: str,
    cparam: np.ndarray,
    flag: np.ndarray,
    snr: Optional[np.ndarray],
    weight: Optional[np.ndarray],
    paramerr: Optional[np.ndarray],
    times: np.ndarray,
    intervals: np.ndarray,
    field_ids: np.ndarray,
    spw_ids: np.ndarray,
    ant1: np.ndarray,
    ant2: np.ndarray,
    scan_numbers: np.ndarray,
    obs_ids: np.ndarray,
    ant_mapping: Dict[int, int],
    target_ms: str,
) -> None:
    """
    Write a 1-SPW, n_spw-channel B Jones caltable consolidated from a multi-SPW
    source G Jones caltable.
    """
    from casatools import table

    # Read source SPW frequencies
    tb_spw = table()
    tb_spw.open(os.path.join(src_path, "SPECTRAL_WINDOW"))
    try:
        n_spws = tb_spw.nrows()
        src_chan_freqs = []
        src_ref_freqs = []
        for s in range(n_spws):
            cf = np.asarray(tb_spw.getcell("CHAN_FREQ", s), dtype=np.float64)
            if cf.size != 1:
                raise ValueError(
                    f"Expected 1 channel per SPW in multi-SPW caltable {src_path}, "
                    f"got {cf.size} in SPW {s}."
                )
            src_chan_freqs.append(float(cf[0]))
            src_ref_freqs.append(float(tb_spw.getcell("REF_FREQUENCY", s)))
    finally:
        tb_spw.close()

    # Order SPWs by ascending centre frequency
    spw_order = np.argsort(src_chan_freqs)
    spw_to_chan = {int(spw_id): ch_idx for ch_idx, spw_id in enumerate(spw_order)}
    ordered_freqs = np.array([src_chan_freqs[s] for s in spw_order], dtype=np.float64)

    # Derive per-channel widths from spacing between adjacent SPW centres
    if n_spws > 1:
        diffs = np.diff(ordered_freqs)
        chan_widths = np.empty(n_spws, dtype=np.float64)
        chan_widths[0] = diffs[0]
        chan_widths[-1] = diffs[-1]
        if n_spws > 2:
            chan_widths[1:-1] = 0.5 * (diffs[:-1] + diffs[1:])
    else:
        chan_widths = np.array([1.0e6], dtype=np.float64)

    # Filter to mapped antennas
    keep_mask = np.array([int(a) in ant_mapping for a in ant1], dtype=bool)
    if not np.any(keep_mask):
        raise ValueError(f"No rows remain after antenna mapping for {src_path}.")

    f_times = times[keep_mask]
    f_intervals = intervals[keep_mask]
    f_fields = field_ids[keep_mask]
    f_spws = spw_ids[keep_mask]
    f_ant1 = np.array([ant_mapping[int(a)] for a in ant1[keep_mask]], dtype=np.int32)
    f_ant2 = np.array(
        [ant_mapping[int(a)] if int(a) in ant_mapping else int(a) for a in ant2[keep_mask]],
        dtype=np.int32,
    )
    f_scans = scan_numbers[keep_mask]
    f_obs = obs_ids[keep_mask]
    f_cparam = cparam[:, 0, keep_mask]    # (2, n_kept)
    f_flag = flag[:, 0, keep_mask]        # (2, n_kept)
    f_snr = snr[:, 0, keep_mask] if snr is not None else None
    f_weight = weight[:, 0, keep_mask] if weight is not None else None
    f_paramerr = paramerr[:, 0, keep_mask] if paramerr is not None else None

    slot_times, row_slots = cluster_spw_timestamps(f_times, f_spws)

    # Build unique output rows keyed by (slot_idx, field_id, obs_id, ant1)
    row_keys_dict: Dict[Tuple[int, int, int, int], int] = {}
    out_slot_list: List[int] = []
    out_field_list: List[int] = []
    out_obs_list: List[int] = []
    out_ant1_list: List[int] = []
    out_ant2_list: List[int] = []
    out_scan_list: List[int] = []
    out_interval_list: List[float] = []

    # Sort input rows deterministically by (slot, field, obs, ant1)
    sort_idx = np.lexsort((f_ant1, f_obs, f_fields, row_slots))
    for i in sort_idx:
        key = (int(row_slots[i]), int(f_fields[i]), int(f_obs[i]), int(f_ant1[i]))
        if key not in row_keys_dict:
            row_keys_dict[key] = len(out_slot_list)
            out_slot_list.append(int(row_slots[i]))
            out_field_list.append(int(f_fields[i]))
            out_obs_list.append(int(f_obs[i]))
            out_ant1_list.append(int(f_ant1[i]))
            out_ant2_list.append(int(f_ant2[i]))
            out_scan_list.append(int(f_scans[i]))
            out_interval_list.append(float(f_intervals[i]))

    n_out = len(out_slot_list)
    out_times = np.array([slot_times[s] for s in out_slot_list], dtype=np.float64)
    out_intervals = np.array(out_interval_list, dtype=np.float64)
    out_fields = np.array(out_field_list, dtype=np.int32)
    out_spws = np.zeros(n_out, dtype=np.int32)
    out_ant1 = np.array(out_ant1_list, dtype=np.int32)
    out_ant2 = np.array(out_ant2_list, dtype=np.int32)
    out_scans = np.array(out_scan_list, dtype=np.int32)
    out_obs = np.array(out_obs_list, dtype=np.int32)

    out_cparam = np.ones((2, n_spws, n_out), dtype=cparam.dtype)
    out_flag = np.ones((2, n_spws, n_out), dtype=bool)
    out_snr = np.zeros((2, n_spws, n_out), dtype=snr.dtype) if snr is not None else None
    out_weight = np.zeros((2, n_spws, n_out), dtype=weight.dtype) if weight is not None else None
    out_paramerr = np.zeros((2, n_spws, n_out), dtype=paramerr.dtype) if paramerr is not None else None

    for i in sort_idx:
        key = (int(row_slots[i]), int(f_fields[i]), int(f_obs[i]), int(f_ant1[i]))
        r = row_keys_dict[key]
        ch = spw_to_chan[int(f_spws[i])]
        out_cparam[:, ch, r] = f_cparam[:, i]
        out_flag[:, ch, r] = f_flag[:, i]
        if out_snr is not None and f_snr is not None:
            out_snr[:, ch, r] = f_snr[:, i]
        if out_weight is not None and f_weight is not None:
            out_weight[:, ch, r] = f_weight[:, i]
        if out_paramerr is not None and f_paramerr is not None:
            out_paramerr[:, ch, r] = f_paramerr[:, i]

    # Copy source caltable structure to a temporary path, then rewrite main table + subtables
    tmp_path = f"{dst_path}.tmp.{os.getpid()}"
    remove_ms_safely(tmp_path, ignore_errors=True)
    shutil.copytree(src_path, tmp_path)

    try:
        tb = table()
        tb.open(tmp_path, nomodify=False)
        try:
            # Resize main table to n_out rows
            cur_rows = tb.nrows()
            if cur_rows > 0:
                tb.removerows(list(range(cur_rows)))
            tb.addrows(n_out)

            tb.putcol("TIME", out_times)
            tb.putcol("FIELD_ID", out_fields)
            tb.putcol("SPECTRAL_WINDOW_ID", out_spws)
            tb.putcol("ANTENNA1", out_ant1)
            tb.putcol("ANTENNA2", out_ant2)
            tb.putcol("INTERVAL", out_intervals)
            tb.putcol("SCAN_NUMBER", out_scans)
            tb.putcol("OBSERVATION_ID", out_obs)
            tb.putcol("CPARAM", out_cparam)
            tb.putcol("FLAG", out_flag)
            if out_snr is not None:
                tb.putcol("SNR", out_snr)
            if out_weight is not None:
                tb.putcol("WEIGHT", out_weight)
            if out_paramerr is not None:
                tb.putcol("PARAMERR", out_paramerr)

            # Promote VisCal metadata from G Jones to B Jones for multi-channel support
            tb.putkeyword("VisCal", "B Jones")
            info = tb.info()
            info["subType"] = "B Jones"
            tb.putinfo(info)
            tb.flush()
        finally:
            tb.close()

        # Update SPECTRAL_WINDOW subtable to 1 SPW with n_spws channels
        tb_spw = table()
        tb_spw.open(os.path.join(tmp_path, "SPECTRAL_WINDOW"), nomodify=False)
        try:
            if tb_spw.nrows() > 1:
                tb_spw.removerows(list(range(1, tb_spw.nrows())))
            tb_spw.putcell("NUM_CHAN", 0, int(n_spws))
            tb_spw.putcell("CHAN_FREQ", 0, ordered_freqs)
            tb_spw.putcell("CHAN_WIDTH", 0, chan_widths)
            tb_spw.putcell("EFFECTIVE_BW", 0, chan_widths)
            tb_spw.putcell("RESOLUTION", 0, chan_widths)
            tb_spw.putcell("REF_FREQUENCY", 0, float(ordered_freqs[0] - 0.5 * chan_widths[0]))
            tb_spw.putcell("TOTAL_BANDWIDTH", 0, float(np.sum(chan_widths)))
            tb_spw.flush()
        finally:
            tb_spw.close()

        # Replace ANTENNA subtable with target CRACO MS ANTENNA subtable
        _replace_antenna_subtable(target_ms, tmp_path)

        remove_ms_safely(dst_path, ignore_errors=True)
        os.rename(tmp_path, dst_path)
    except Exception:
        remove_ms_safely(tmp_path, ignore_errors=True)
        raise


def _replace_antenna_subtable(target_ms: str, caltable_path: str) -> None:
    from casatools import table

    src_ant = os.path.join(target_ms, "ANTENNA")
    dst_ant = os.path.join(caltable_path, "ANTENNA")
    if os.path.isdir(dst_ant):
        shutil.rmtree(dst_ant)
    tb = table()
    tb.open(src_ant)
    try:
        tb.copy(newtablename=dst_ant)
    finally:
        tb.close()


def detect_caltable_format(table_path: str) -> str:
    """
    Identify whether ``table_path`` is a CASA caltable or an ASKAPsoft selfcal table.

    Returns ``'casa'`` or ``'askapsoft_selfcal'``.
    """
    from casatools import table

    tb = table()
    tb.open(table_path)
    try:
        cols = set(tb.colnames())
    finally:
        tb.close()

    if "CPARAM" in cols:
        return "casa"
    if "GAIN" in cols and "GAIN_VALID" in cols:
        return "askapsoft_selfcal"
    raise ValueError(
        f"Unrecognised calibration table schema in {table_path}: columns={sorted(cols)}"
    )


def extract_askapsoft_selfcal_gains(
    gain: np.ndarray,
    gain_valid: np.ndarray,
    times: np.ndarray,
    time_units: str = "d",
    beam: Optional[int] = None,
) -> Tuple[np.ndarray, np.ndarray, np.ndarray, np.ndarray, np.ndarray, int, int]:
    """
    Extract per-(time, antenna) dual-polarisation gains from ASKAPsoft selfcal arrays.

    Args:
        gain: Complex gain array of shape ``(n_time, n_beam, n_ant, n_pol)``.
        gain_valid: Boolean validity array of identical shape (``True`` = valid).
        times: 1D epoch array of shape ``(n_time,)``.
        time_units: Quantum unit of ``times`` (``'d'`` for MJD days or ``'s'`` for MJD seconds).
        beam: Expected beam index (used to disambiguate multi-beam tables).

    Returns:
        ``(row_times_s, row_intervals_s, cparam, flag, ant_ids, n_ant, beam_slot)``
        where ``cparam`` and ``flag`` have CASA layout ``(n_pol, 1, n_row)`` with
        ``n_row = n_time * n_ant`` ordered by ``(time_idx, ant_idx)``.
    """
    if gain.ndim != 4 or gain_valid.shape != gain.shape:
        raise ValueError(
            f"Expected 4D GAIN and matching GAIN_VALID; got {gain.shape} and {gain_valid.shape}."
        )

    n_time, n_beam, n_ant, n_pol = gain.shape
    times_arr = np.asarray(times, dtype=np.float64)
    if times_arr.shape != (n_time,):
        raise ValueError(
            f"TIME shape {times_arr.shape} does not match GAIN time axis ({n_time},)."
        )

    unit_clean = str(time_units).strip().lower()
    if unit_clean in ("d", "day", "days"):
        times_s = times_arr * _SECONDS_PER_DAY
    elif unit_clean in ("s", "sec", "second", "seconds"):
        times_s = times_arr.copy()
    else:
        raise ValueError(
            f"Unsupported TIME QuantumUnits '{time_units}' in ASKAPsoft selfcal table."
        )

    valid_bool = np.asarray(gain_valid, dtype=bool)
    populated_slots = [int(b) for b in range(n_beam) if np.any(valid_bool[:, b, :, :])]
    if len(populated_slots) == 1:
        beam_slot = populated_slots[0]
    elif beam is not None and beam in populated_slots:
        beam_slot = int(beam)
    elif len(populated_slots) == 0:
        beam_slot = 0
    else:
        raise ValueError(
            f"Ambiguous multi-beam ASKAPsoft selfcal table: populated beam slots "
            f"{populated_slots}, requested beam={beam}."
        )

    # Slice selected beam slot -> (n_time, n_ant, n_pol)
    g_beam = np.asarray(gain[:, beam_slot, :, :], dtype=np.complex128)
    v_beam = valid_bool[:, beam_slot, :, :]

    # Flatten (n_time, n_ant) -> n_row ordered by (time_idx, ant_idx)
    n_row = n_time * n_ant
    cparam = np.transpose(g_beam.reshape(n_row, n_pol), (1, 0))[:, np.newaxis, :]
    flag = np.transpose((~v_beam).reshape(n_row, n_pol), (1, 0))[:, np.newaxis, :]

    row_times_s = np.repeat(times_s, n_ant)
    ant_ids = np.tile(np.arange(n_ant, dtype=np.int32), n_time)

    unique_t = np.sort(np.unique(times_s))
    if len(unique_t) > 1:
        diffs = np.diff(unique_t)
        pos_diffs = diffs[diffs > 0]
        med_dt = float(np.median(pos_diffs)) if len(pos_diffs) > 0 else 0.0
    else:
        med_dt = 0.0
    row_intervals_s = np.full(n_row, med_dt, dtype=np.float64)

    return row_times_s, row_intervals_s, cparam, flag, ant_ids, n_ant, beam_slot


def adapt_askapsoft_selfcal_table(
    src_tab: str,
    dst_caltable: str,
    target_ms: str,
    beam: Optional[int] = None,
    pos_tol_m: float = 1.0,
    clobber: bool = True,
) -> str:
    """
    Convert an ASKAPsoft continuum self-calibration table (``calparameters.selfcal.*.tab``)
    into a CASA 1-SPW, 1-channel single-polarisation G Jones caltable for CRACO.

    ASKAPsoft selfcal tables do not carry an ``ANTENNA`` subtable; axis 2 uses
    ASKAP's canonical 0-based antenna ordering (``0..35`` -> ``ak01..ak36``),
    which is matched against the target CRACO MS ``ANTENNA`` subtable by
    canonical name/station.
    """
    from casatools import calibrater, table

    if os.path.exists(dst_caltable) and not clobber:
        print(f"Adapted caltable already exists (skipping): {dst_caltable}")
        return dst_caltable

    os.makedirs(os.path.dirname(os.path.abspath(dst_caltable)), exist_ok=True)

    tb = table()
    tb.open(src_tab)
    try:
        times_raw = np.asarray(tb.getcol("TIME"), dtype=np.float64)
        time_kw = tb.getcolkeywords("TIME")
        q_units = time_kw.get("QuantumUnits", None)
        if q_units is None or len(q_units) == 0:
            raise ValueError(
                f"TIME column in {src_tab} is missing required QuantumUnits keyword."
            )
        time_unit = str(q_units[0])
        # casatools returns (n_pol, n_ant, n_beam, n_time) -> transpose to (n_time, n_beam, n_ant, n_pol)
        gain_ct = tb.getcol("GAIN")
        valid_ct = tb.getcol("GAIN_VALID")
    finally:
        tb.close()

    if gain_ct.ndim != 4:
        raise ValueError(
            f"Expected 4D GAIN column in {src_tab}; got shape {gain_ct.shape}."
        )
    gain = np.transpose(gain_ct, (3, 2, 1, 0))
    gain_valid = np.transpose(valid_ct, (3, 2, 1, 0))

    row_times_s, row_intervals_s, cparam, flag, src_ant1, n_ant, beam_slot = (
        extract_askapsoft_selfcal_gains(
            gain=gain,
            gain_valid=gain_valid,
            times=times_raw,
            time_units=time_unit,
            beam=beam,
        )
    )

    # Map canonical ASKAP antenna indices (ak01..akNN) to target CRACO MS antenna IDs
    src_names = [f"ak{i + 1:02d}" for i in range(n_ant)]
    src_stations = ["ASKAP"] * n_ant
    dst_names, dst_stations, dst_pos = _read_antenna_subtable(target_ms)
    if not np.all(np.isfinite(dst_pos)):
        raise ValueError(f"Target MS {target_ms} ANTENNA POSITION contains non-finite values.")
    ant_mapping = build_antenna_mapping(
        src_names,
        src_stations,
        None,
        dst_names,
        dst_stations,
        dst_pos,
        pos_tol_m=pos_tol_m,
    )

    out_cparam, out_flag, _, _, diag = combine_dualpol_to_stokes_i(cparam, flag)

    keep_mask = np.array([int(a) in ant_mapping for a in src_ant1], dtype=bool)
    if not np.any(keep_mask):
        raise ValueError(f"No rows remain after antenna mapping for {src_tab}.")

    f_times = row_times_s[keep_mask]
    f_intervals = row_intervals_s[keep_mask]
    f_ant1 = np.array([ant_mapping[int(a)] for a in src_ant1[keep_mask]], dtype=np.int32)
    n_out = len(f_times)
    f_ant2 = np.full(n_out, -1, dtype=np.int32)
    f_fields = np.zeros(n_out, dtype=np.int32)
    f_spws = np.zeros(n_out, dtype=np.int32)
    f_scans = np.zeros(n_out, dtype=np.int32)
    f_obs = np.zeros(n_out, dtype=np.int32)

    f_cparam = out_cparam[:, :, keep_mask].astype(np.complex64)
    f_flag = out_flag[:, :, keep_mask].astype(bool)
    f_paramerr = np.zeros(f_cparam.shape, dtype=np.float32)
    f_snr = np.where(~f_flag, 100.0, 0.0).astype(np.float32)
    f_weight = np.where(~f_flag, 1.0, 0.0).astype(np.float32)

    valid_p0 = ~f_flag[0, 0, :]
    amp_med = float(np.median(np.abs(f_cparam[0, 0, valid_p0]))) if np.any(valid_p0) else float("nan")
    ph_std = (
        float(np.std(np.angle(f_cparam[0, 0, valid_p0], deg=True)))
        if np.any(valid_p0)
        else float("nan")
    )
    print(
        f"Converting ASKAPsoft selfcal {os.path.basename(src_tab)} -> {os.path.basename(dst_caltable)}: "
        f"beam_slot={beam_slot}, n_time={len(times_raw)}, dt={f_intervals[0]:.1f}s, "
        f"mapped_ants={len(ant_mapping)}/{n_ant}, "
        f"both_valid={diag['n_both_valid']}, only_x={diag['n_only_x']}, "
        f"only_y={diag['n_only_y']}, flagged={diag['n_flagged']}, "
        f"amp_med={amp_med:.4f}, phase_std={ph_std:.2f} deg, "
        f"xy_phase_med={diag['xy_phase_med_deg']:.2f} deg "
        f"(std={diag['xy_phase_std_deg']:.2f} deg)"
    )
    if diag["xy_phase_warning"]:
        print(
            f"WARN: Large median X-Y phase offset ({diag['xy_phase_med_deg']:.2f} deg) "
            f"in {os.path.basename(src_tab)}; verify upstream polarisation calibration."
        )

    tmp_path = f"{dst_caltable}.tmp.{os.getpid()}"
    remove_ms_safely(tmp_path, ignore_errors=True)

    try:
        cb = calibrater()
        cb.open(target_ms, addcorr=False, addmodel=False)
        try:
            cb.createcaltable(tmp_path, "Complex", "G Jones", True)
        finally:
            cb.close()

        tb_out = table()
        tb_out.open(tmp_path, nomodify=False)
        try:
            tb_out.addrows(n_out)
            tb_out.putcol("TIME", f_times)
            tb_out.putcol("FIELD_ID", f_fields)
            tb_out.putcol("SPECTRAL_WINDOW_ID", f_spws)
            tb_out.putcol("ANTENNA1", f_ant1)
            tb_out.putcol("ANTENNA2", f_ant2)
            tb_out.putcol("INTERVAL", f_intervals)
            tb_out.putcol("SCAN_NUMBER", f_scans)
            tb_out.putcol("OBSERVATION_ID", f_obs)
            tb_out.putcol("CPARAM", f_cparam)
            tb_out.putcol("PARAMERR", f_paramerr)
            tb_out.putcol("FLAG", f_flag)
            tb_out.putcol("SNR", f_snr)
            tb_out.putcol("WEIGHT", f_weight)
            tb_out.flush()
        finally:
            tb_out.close()

        remove_ms_safely(dst_caltable, ignore_errors=True)
        os.rename(tmp_path, dst_caltable)
    except Exception:
        remove_ms_safely(tmp_path, ignore_errors=True)
        raise

    return dst_caltable


def adapt_single_caltable(
    src_caltable: str,
    dst_caltable: str,
    target_ms: str,
    pos_tol_m: float = 1.0,
    clobber: bool = True,
    beam: Optional[int] = None,
) -> str:
    """
    Adapt a single continuum selfcal table for CRACO without modifying the source.

    Dispatches automatically between ASKAPsoft ``calparameters.selfcal.*.tab``
    tables and CASA gaincal ``.G*`` tables.

    Handles:
      - Dual-pol (XX, YY) -> Stokes I single-pol (pol 0 populated, pol 1 flagged).
      - Antenna ID remapping by canonical name/station + ECEF position check.
      - Multi-SPW -> 1-SPW multi-channel B Jones consolidation (CASA tables) or
        broadband 1-SPW G Jones generation (ASKAPsoft tables).
    """
    from casatools import table

    if os.path.exists(dst_caltable) and not clobber:
        print(f"Adapted caltable already exists (skipping): {dst_caltable}")
        return dst_caltable

    fmt = detect_caltable_format(src_caltable)
    if fmt == "askapsoft_selfcal":
        return adapt_askapsoft_selfcal_table(
            src_tab=src_caltable,
            dst_caltable=dst_caltable,
            target_ms=target_ms,
            beam=beam,
            pos_tol_m=pos_tol_m,
            clobber=clobber,
        )

    os.makedirs(os.path.dirname(os.path.abspath(dst_caltable)), exist_ok=True)

    # Read ANTENNA subtables and build mapping
    src_names, src_stations, src_pos = _read_antenna_subtable(src_caltable)
    dst_names, dst_stations, dst_pos = _read_antenna_subtable(target_ms)
    ant_mapping = build_antenna_mapping(
        src_names, src_stations, src_pos,
        dst_names, dst_stations, dst_pos,
        pos_tol_m=pos_tol_m,
    )

    tb = table()
    tb.open(src_caltable)
    try:
        nrows = tb.nrows()
        cparam = tb.getcol("CPARAM")
        flag = tb.getcol("FLAG")
        snr = tb.getcol("SNR") if (nrows > 0 and tb.iscelldefined("SNR", 0)) else None
        weight = tb.getcol("WEIGHT") if (nrows > 0 and tb.iscelldefined("WEIGHT", 0)) else None
        paramerr = tb.getcol("PARAMERR") if (nrows > 0 and tb.iscelldefined("PARAMERR", 0)) else None
        times = tb.getcol("TIME")
        intervals = tb.getcol("INTERVAL")
        field_ids = tb.getcol("FIELD_ID")
        spw_ids = tb.getcol("SPECTRAL_WINDOW_ID")
        ant1 = tb.getcol("ANTENNA1")
        ant2 = tb.getcol("ANTENNA2")
        scan_numbers = tb.getcol("SCAN_NUMBER")
        obs_ids = tb.getcol("OBSERVATION_ID")
    finally:
        tb.close()

    tb_spw = table()
    tb_spw.open(os.path.join(src_caltable, "SPECTRAL_WINDOW"))
    try:
        n_spws = tb_spw.nrows()
    finally:
        tb_spw.close()

    out_cparam, out_flag, out_snr, out_weight, diag = combine_dualpol_to_stokes_i(
        cparam, flag, snr=snr, weight=weight
    )

    print(
        f"Adapting {os.path.basename(src_caltable)} -> {os.path.basename(dst_caltable)}: "
        f"n_spws={n_spws}, mapped_ants={len(ant_mapping)}/{len(src_names)}, "
        f"both_valid={diag['n_both_valid']}, only_x={diag['n_only_x']}, "
        f"only_y={diag['n_only_y']}, flagged={diag['n_flagged']}, "
        f"xy_phase_med={diag['xy_phase_med_deg']:.2f} deg "
        f"(std={diag['xy_phase_std_deg']:.2f} deg)"
    )
    if diag["xy_phase_warning"]:
        print(
            f"WARN: Large median X-Y phase offset ({diag['xy_phase_med_deg']:.2f} deg) "
            f"in {os.path.basename(src_caltable)}; verify upstream polarisation calibration."
        )

    if n_spws > 1:
        _collapse_multispw_to_single_spw(
            src_path=src_caltable,
            dst_path=dst_caltable,
            cparam=out_cparam,
            flag=out_flag,
            snr=out_snr,
            weight=out_weight,
            paramerr=paramerr,
            times=times,
            intervals=intervals,
            field_ids=field_ids,
            spw_ids=spw_ids,
            ant1=ant1,
            ant2=ant2,
            scan_numbers=scan_numbers,
            obs_ids=obs_ids,
            ant_mapping=ant_mapping,
            target_ms=target_ms,
        )
    else:
        # Single-SPW table: remap antennas and write pol-reduced columns in place on a copy
        keep_mask = np.array([int(a) in ant_mapping for a in ant1], dtype=bool)
        if not np.any(keep_mask):
            raise ValueError(f"No rows remain after antenna mapping for {src_caltable}.")

        new_ant1 = np.array([ant_mapping[int(a)] for a in ant1[keep_mask]], dtype=np.int32)
        new_ant2 = np.array(
            [ant_mapping[int(a)] if int(a) in ant_mapping else int(a) for a in ant2[keep_mask]],
            dtype=np.int32,
        )

        tmp_path = f"{dst_caltable}.tmp.{os.getpid()}"
        remove_ms_safely(tmp_path, ignore_errors=True)
        shutil.copytree(src_caltable, tmp_path)
        try:
            tb = table()
            tb.open(tmp_path, nomodify=False)
            try:
                drop_rows = np.where(~keep_mask)[0].tolist()
                if drop_rows:
                    tb.removerows(drop_rows)
                tb.putcol("ANTENNA1", new_ant1)
                tb.putcol("ANTENNA2", new_ant2)
                tb.putcol("CPARAM", out_cparam[:, :, keep_mask])
                tb.putcol("FLAG", out_flag[:, :, keep_mask])
                if out_snr is not None:
                    tb.putcol("SNR", out_snr[:, :, keep_mask])
                if out_weight is not None:
                    tb.putcol("WEIGHT", out_weight[:, :, keep_mask])
                tb.flush()
            finally:
                tb.close()

            _replace_antenna_subtable(target_ms, tmp_path)
            remove_ms_safely(dst_caltable, ignore_errors=True)
            os.rename(tmp_path, dst_caltable)
        except Exception:
            remove_ms_safely(tmp_path, ignore_errors=True)
            raise

    return dst_caltable


def adapt_beam_caltables(
    source_cal_dir: str,
    output_cal_dir: str,
    target_ms: str,
    beam: int,
    pos_tol_m: float = 1.0,
    clobber: bool = True,
) -> List[str]:
    """
    Discover and adapt all available continuum G1..GN caltables for a beam.

    Returns the ordered list of adapted caltable paths (empty if no valid
    continuum caltables exist for this beam).
    """
    src_tables, failed_flag = discover_continuum_caltables(source_cal_dir, beam)
    if failed_flag is not None:
        print(
            f"WARN: Beam {beam:02d} has continuum selfcal failure flag: {failed_flag} "
            f"({len(src_tables)} valid G* table(s) available)."
        )

    if not src_tables:
        print(
            f"WARN: Beam {beam:02d} has no valid continuum selfcal G* tables in "
            f"{source_cal_dir}."
        )
        return []

    os.makedirs(output_cal_dir, exist_ok=True)
    adapted: List[str] = []
    for idx, src in enumerate(src_tables, start=1):
        base = os.path.basename(src.rstrip("/"))
        if is_askapsoft_selfcal_path(src):
            out_name = f"{os.path.splitext(base)[0]}.G{idx}"
        else:
            out_name = base
        dst = os.path.join(output_cal_dir, out_name)
        adapt_single_caltable(
            src_caltable=src,
            dst_caltable=dst,
            target_ms=target_ms,
            pos_tol_m=pos_tol_m,
            clobber=clobber,
            beam=beam,
        )
        adapted.append(dst)

    return adapted


def apply_adapted_caltables_to_ms(
    msname: str,
    caltables: List[str],
    outputvis: str,
    applymode: str = "calflag",
    interp: str = "linear,nearest",
    delete_previous: bool = False,
) -> str:
    """
    Apply adapted continuum selfcal tables to a CRACO MS and split CORRECTED_DATA
    to ``outputvis``.
    """
    from casatasks import applycal, split

    if outputvis == msname:
        raise ValueError(f"Output MS path matches input MS path: {outputvis}")

    if not caltables:
        print(
            f"WARN: No adapted caltables to apply; copying {msname} -> {outputvis} "
            f"(retaining bandpass-only calibration)."
        )
        remove_ms_safely(outputvis)
        shutil.copytree(msname, outputvis)
        validate_and_clean_ms(msname, outputvis, delete_previous=delete_previous)
        return outputvis

    print(
        f"Applying {len(caltables)} adapted continuum caltable(s) to {msname} "
        f"(applymode={applymode}, interp={interp})"
    )
    applycal(
        vis=msname,
        gaintable=caltables,
        gainfield=[""] * len(caltables),
        interp=[interp] * len(caltables),
        applymode=applymode,
        calwt=False,
        flagbackup=False,
    )

    remove_ms_safely(outputvis)
    print(f"Splitting CORRECTED_DATA: {msname} -> {outputvis}")
    split(vis=msname, outputvis=outputvis, datacolumn="corrected")
    validate_and_clean_ms(msname, outputvis, delete_previous=delete_previous)
    print(f"Completed continuum selfcal application: {outputvis}")
    return outputvis


def derive_output_ms_path(
    msname: str,
    index: int,
    output_suffix: Optional[str] = None,
) -> str:
    """
    Derive the calibrated MS path from ``msname``.

    By default replaces ``.calB0.ms`` with ``.calG{index}.ms`` (or
    ``.<output_suffix>.ms`` when ``output_suffix`` is supplied, e.g.
    ``selfcal_1``).
    """
    suffix = output_suffix if output_suffix else f"calG{index}"
    if ".calB0.ms" in msname:
        return msname.replace(".calB0.ms", f".{suffix}.ms")
    if msname.endswith(".ms"):
        return msname[:-3] + f".{suffix}.ms"
    raise ValueError(f"Unexpected MS filename (missing .ms suffix): {msname}")


def parse_args() -> argparse.Namespace:
    parser = argparse.ArgumentParser(
        description=(
            "Adapt continuum scienceData selfcal tables for CRACO and apply them "
            "to averaged CRACO Measurement Sets."
        )
    )
    parser.add_argument("--sbid", required=True, help="Scheduling Block ID, e.g. SB82418")
    parser.add_argument("--data-root", required=True, help="Root directory containing <SBID>")
    parser.add_argument(
        "--pattern",
        default="20????????????/*beam{beam:02d}*.20????????????.calB0.ms",
        help="Relative MS glob under data-root/SBID",
    )
    parser.add_argument(
        "--source-cal-dir",
        default="auto",
        help=(
            "Continuum caltable directory (relative to data-root/SBID, absolute, or 'auto' "
            "to prefer CalibrationTables/<field>/calparameters.selfcal.*.tab and fall back "
            "to continuum_visibilities/caltables)"
        ),
    )
    parser.add_argument(
        "--output-cal-dir",
        default="caltables_from_continuum",
        help="Output directory for adapted CRACO caltables (relative to data-root/SBID or absolute)",
    )
    parser.add_argument("--beam", type=int, required=True, help="Beam index (0..35)")
    parser.add_argument(
        "--index",
        type=int,
        default=1,
        help="Calibration index for output MS naming (default: 1 -> .calG1.ms)",
    )
    parser.add_argument(
        "--output-suffix",
        default=None,
        help="Explicit output MS suffix replacing calB0 (default: calG<index>)",
    )
    parser.add_argument(
        "--applymode",
        default="calflag",
        choices=["calflag", "calonly", "flagonly", "trial"],
        help="CASA applycal applymode (default: calflag)",
    )
    parser.add_argument(
        "--interp",
        default="linear,nearest",
        help="CASA applycal time,freq interpolation mode (default: linear,nearest)",
    )
    parser.add_argument(
        "--adapt-only",
        action="store_true",
        help="Only adapt caltables without running applycal/split on the MS",
    )
    parser.add_argument(
        "--no-clobber",
        action="store_true",
        help="Skip re-adapting caltables that already exist in output-cal-dir",
    )
    parser.add_argument(
        "--delete-previous",
        action="store_true",
        help="Delete input MS after validated split",
    )
    return parser.parse_args()


def _resolve_dir(data_root: str, sbid: str, path: str) -> str:
    if os.path.isabs(path):
        return path
    return os.path.join(data_root, sbid, path)


def main() -> None:
    args = parse_args()

    if not args.adapt_only and not ensure_casa_applycal():
        sys.exit(1)

    ms_list = find_ms_files(args.data_root, args.sbid, args.pattern, args.beam)
    if not ms_list:
        print(
            f"ERROR: No MS found under '{args.data_root}/{args.sbid}' for beam "
            f"{args.beam:02d} with pattern '{args.pattern}'",
            file=sys.stderr,
        )
        sys.exit(1)

    source_cal_dir = resolve_source_cal_dir(
        args.data_root, args.sbid, args.source_cal_dir, args.beam
    )
    output_cal_dir = _resolve_dir(args.data_root, args.sbid, args.output_cal_dir)

    adapted_tables = adapt_beam_caltables(
        source_cal_dir=source_cal_dir,
        output_cal_dir=output_cal_dir,
        target_ms=ms_list[0],
        beam=args.beam,
        clobber=not args.no_clobber,
    )

    if args.adapt_only:
        print(f"Adapt-only complete for beam {args.beam:02d}: {len(adapted_tables)} table(s).")
        return

    for msname in ms_list:
        outputvis = derive_output_ms_path(msname, args.index, output_suffix=args.output_suffix)
        apply_adapted_caltables_to_ms(
            msname=msname,
            caltables=adapted_tables,
            outputvis=outputvis,
            applymode=args.applymode,
            interp=args.interp,
            delete_previous=args.delete_previous,
        )


if __name__ == "__main__":
    main()
