#!/bin/bash
#SBATCH --job-name=fastducc_agg
#SBATCH --output=logs/fastducc_agg_%A_%a.out
#SBATCH --error=logs/fastducc_agg_%A_%a.err
#SBATCH --time=00:30:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=8G

set -euo pipefail

# Env overrides
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
CHUNK_GLOB=${CHUNK_GLOB:-202?*}

USE_CONTAINER=${USE_CONTAINER:-False}
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
CRYSTALBALL_SIF="${CRYSTALBALL_SIF:-${CONTAINER_DIR:+${CONTAINER_DIR}/casacore.sif}}"

root="${DATA_ROOT}/${SBID}"

# Discover chunk directories (sub-observations)
shopt -s nullglob
chunkdirs=("${root}"/${CHUNK_GLOB})
shopt -u nullglob

if [[ ${#chunkdirs[@]} -eq 0 ]]; then
  echo "WARN: No chunk directories found under '${root}' matching '${CHUNK_GLOB}'"
  exit 0
fi

idx=${SLURM_ARRAY_TASK_ID:-0}
if (( idx < 0 || idx >= ${#chunkdirs[@]} )); then
  echo "ERROR: SLURM_ARRAY_TASK_ID=${idx} out of range (0..$(( ${#chunkdirs[@]} - 1 )))"
  exit 2
fi

chunkdir="${chunkdirs[$idx]}"
CANDIDATES_SUBDIR=${CANDIDATES_SUBDIR:-candidates}
cand_outdir="${chunkdir}/${CANDIDATES_SUBDIR}"
echo "Aggregating candidates for chunkdir: ${chunkdir} (subdir=${CANDIDATES_SUBDIR})"

# Ensure output directory exists
mkdir -p "${cand_outdir}"

# Runtime environment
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

MAX_N_CANDIDATES_PER_SOURCE=${MAX_N_CANDIDATES_PER_SOURCE:-100}

# Run both kinds
${FASTDUCC} aggregate --obs-root "${chunkdir}/" --kind boxcar --pattern "${cand_outdir}/*_boxcar_all.csv" --outdir "${cand_outdir}/" --max-n-candidates-per-source "${MAX_N_CANDIDATES_PER_SOURCE}"
${FASTDUCC} aggregate --obs-root "${chunkdir}/" --kind variance --pattern "${cand_outdir}/*_variance_all.csv" --outdir "${cand_outdir}/" --max-n-candidates-per-source "${MAX_N_CANDIDATES_PER_SOURCE}"

echo "Done: ${chunkdir}"
