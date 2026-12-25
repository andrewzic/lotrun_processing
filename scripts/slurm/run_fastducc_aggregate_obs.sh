#!/bin/bash
#SBATCH --job-name=fastducc_obsagg
#SBATCH --time=00:30:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=8G
#SBATCH --output=logs/fastducc_obsagg_%A.out
#SBATCH --error=logs/fastducc_obsagg_%A.err

set -euo pipefail

USE_CONTAINER=${USE_CONTAINER:-False}
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
CRYSTALBALL_SIF="${CRYSTALBALL_SIF:-${CONTAINER_DIR:+${CONTAINER_DIR}/casacore.sif}}"

SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"

# Optional overrides (CLI pattern / outdir); you can export these too if you want
KIND_LIST=${KIND_LIST:-"variance boxcar"}   # run both families by default
SKY_TOL_ARCSEC=${SKY_TOL_ARCSEC:-35.0}
OUTDIR_DEFAULT="${DATA_ROOT}/${SBID}/candidates"
OUTDIR=${OUTDIR:-"${OUTDIR_DEFAULT}"}
CHUNK_SUBDIR=${CHUNK_SUBDIR:-""}
CANDIDATES_SUBDIR=${CANDIDATES_SUBDIR:-""}
FD_POL=${FD_POL:-""}

# -------------------- Runtime environment ----------
if [[ "${USE_CONTAINER}" == "True" && -n "${CRYSTALBALL_SIF}" ]]; then
    # container mode
    FASTDUCC=${CRYSTALBALL:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CRYSTALBALL_SIF} fastducc}
else
    # venv mode
    if [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true; fi
    unset PYTHONPATH
    if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
      CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
    fi
    source "${CRYSTALBALL_ENV}/bin/activate"
    FASTDUCC=${CRYSTALBALL:-fastducc}
fi

export PYTHONUNBUFFERED=1
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# -------------------- Run obs-level aggregation for each kind ------------------------
obs_root="${DATA_ROOT}/${SBID}"
outdir="${OUTDIR}"

mkdir -p "${outdir}"

ORGANIZE_EXTRA_FLAGS=${ORGANIZE_EXTRA_FLAGS:-""}

MAX_N_CANDIDATES_PER_SOURCE=${MAX_N_CANDIDATES_PER_SOURCE:-100}
FD_RENDER_SUMMARY_PLOTS=${FD_RENDER_SUMMARY_PLOTS:-1}
FD_SUMMARY_TOP_EVENTS_PER_SOURCE=${FD_SUMMARY_TOP_EVENTS_PER_SOURCE:-5}
CONTINUUM_DIR=${CONTINUUM_DIR:-"${obs_root}/continuum_images"}

plot_flags=()
if [[ "${FD_RENDER_SUMMARY_PLOTS}" == "1" || "${FD_RENDER_SUMMARY_PLOTS}" == "true" || "${FD_RENDER_SUMMARY_PLOTS}" == "True" ]]; then
  plot_flags+=( --render-summary-plots --summary-top-events-per-source "${FD_SUMMARY_TOP_EVENTS_PER_SOURCE}" )
  if [[ -d "${CONTINUUM_DIR}" ]]; then
    plot_flags+=( --continuum-dir "${CONTINUUM_DIR}" )
  fi
fi

pol_flags=()
if [[ -n "${FD_POL}" ]]; then
  pol_flags+=( --pol "${FD_POL}" )
fi

for kind in ${KIND_LIST}; do
  pattern_flags=()
  if [[ -n "${CHUNK_SUBDIR}" || -n "${CANDIDATES_SUBDIR}" ]]; then
    sub_dir="${CHUNK_SUBDIR:-*}"
    cand_sub="${CANDIDATES_SUBDIR:-candidates}"
    pattern_flags+=( --pattern "${obs_root}/${sub_dir}/${cand_sub}/*_${kind}_super_summary.vot" )
  fi
  echo "[ObsAgg] SBID=${SBID} kind=${kind} sky_tol=${SKY_TOL_ARCSEC} outdir=${outdir} max_n=${MAX_N_CANDIDATES_PER_SOURCE} render_plots=${FD_RENDER_SUMMARY_PLOTS} top_events=${FD_SUMMARY_TOP_EVENTS_PER_SOURCE} pol=${FD_POL:-auto}"
  # use fastducc_run.py's CLI entrypoint to dispatch into candidates.aggregate_observation_from_super_summaries
  ${FASTDUCC} aggregate_obs --obs-root "${obs_root}" --kind "${kind}" --sky-tol-arcsec "${SKY_TOL_ARCSEC}" --outdir "${outdir}" --max-n-candidates-per-source "${MAX_N_CANDIDATES_PER_SOURCE}" "${pattern_flags[@]}" "${pol_flags[@]}" "${plot_flags[@]}" ${ORGANIZE_EXTRA_FLAGS}
done

echo "[ObsAgg] Done: outputs in ${outdir}"
