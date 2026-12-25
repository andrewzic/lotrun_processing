#!/usr/bin/env bash
#SBATCH --job-name=fastducc_ds
#SBATCH --output=logs/fastducc_extract_ds_%j.out
#SBATCH --error=logs/fastducc_extract_ds_%j.err
#SBATCH --time=01:30:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=4G

set -euo pipefail

# -------------------- Environment --------------------
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

if [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then
  module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true
fi
unset PYTHONPATH
# shellcheck disable=SC1091
if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
  CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
fi
source "${CRYSTALBALL_ENV}/bin/activate"
export PYTHONUNBUFFERED=1

# -------------------- Observation & Catalogue Selection --------------------
SBID="${SBID:-SB77974}"
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
KIND="${KIND:-boxcar}"
DS_CATALOGUE="${DS_CATALOGUE:-}"
DS_MS_DIR="${DS_MS_DIR:-}"
DS_MS_GLOB_TEMPLATE="${DS_MS_GLOB_TEMPLATE:-**/cracoData*%s*uvsub.ms}"
DS_MIN_SNR="${DS_MIN_SNR:-8.0}"
DS_MIN_DM="${DS_MIN_DM:-}"
DS_MAX_CANDS="${DS_MAX_CANDS:-}"
DS_SOURCE_ID="${DS_SOURCE_ID:-}"

# -------------------- FastDUCC Streaming & Batching --------------------
DS_MAX_BATCH_CANDS="${DS_MAX_BATCH_CANDS:-${DS_MAX_CANDS_PER_PASS:-10}}"
DS_CHUNK_ROWS="${DS_CHUNK_ROWS:-100000}"
DS_POL="${DS_POL:-I}"
DS_DATACOLUMN="${DS_DATACOLUMN:-DATA}"
DS_MIN_UV_DISTANCE_M="${DS_MIN_UV_DISTANCE_M:-${DS_MINUVDIST:-0.0}}"
DS_UPDATE_SUMMARY_PLOTS="${DS_UPDATE_SUMMARY_PLOTS:-true}"
DS_OVERWRITE="${DS_OVERWRITE:-false}"
DS_DRY_RUN="${DS_DRY_RUN:-false}"
DS_VERBOSE="${DS_VERBOSE:-false}"

# -------------------- Dask Parallelisation (matches lotrun_periodicity) --------------------
DS_PARALLEL_MODE="${DS_PARALLEL_MODE:-dask-slurm}"
DS_DASK_MIN_WORKERS="${DS_DASK_MIN_WORKERS:-1}"
DS_DASK_MAX_WORKERS="${DS_DASK_MAX_WORKERS:-${DS_N_WORKERS:-48}}"
DS_DASK_LOCAL_WORKERS="${DS_DASK_LOCAL_WORKERS:-4}"
DS_DASK_LOCAL_MEM="${DS_DASK_LOCAL_MEM:-6GB}"
DS_SLURM_PARTITION="${DS_SLURM_PARTITION:-${DS_QUEUE:-}}"
DS_SLURM_ACCOUNT="${DS_SLURM_ACCOUNT:-${DS_PROJECT:?DS_SLURM_ACCOUNT must be set via config.sh}}"
DS_SLURM_CORES="${DS_SLURM_CORES:-${DS_CPUS:-2}}"
DS_SLURM_MEM="${DS_SLURM_MEM:-${DS_MEM:-6GB}}"
DS_SLURM_WALLTIME="${DS_SLURM_WALLTIME:-${DS_WALLTIME:-00:30:00}}"
DS_SLURM_INTERFACE="${DS_SLURM_INTERFACE:-}"
DS_TARGET_DURATION="${DS_TARGET_DURATION:-1500s}"

mkdir -p "${DATA_ROOT}/${SBID}/candidates" "logs"

cmd=(
  fastducc extract-ds
  --sbid "${SBID}"
  --data-root "${DATA_ROOT}"
  --kind "${KIND}"
  --ms-glob-template "${DS_MS_GLOB_TEMPLATE}"
  --max-batch-cands-per-beam "${DS_MAX_BATCH_CANDS}"
  --chunk-rows "${DS_CHUNK_ROWS}"
  --pol "${DS_POL}"
  --datacolumn "${DS_DATACOLUMN}"
  --min-uv-distance-m "${DS_MIN_UV_DISTANCE_M}"
  --parallel-mode "${DS_PARALLEL_MODE}"
)

[[ -n "${DS_CATALOGUE}" ]] && cmd+=( --catalogue "${DS_CATALOGUE}" )
[[ -n "${DS_MS_DIR}" ]] && cmd+=( --ms-dir "${DS_MS_DIR}" )
[[ -n "${DS_MIN_SNR}" ]] && cmd+=( --min-snr "${DS_MIN_SNR}" )
[[ -n "${DS_MIN_DM}" ]] && cmd+=( --min-dm "${DS_MIN_DM}" )
[[ -n "${DS_MAX_CANDS}" ]] && cmd+=( --max-cands "${DS_MAX_CANDS}" )
[[ -n "${DS_SOURCE_ID}" ]] && cmd+=( --source-id "${DS_SOURCE_ID}" )
[[ "${DS_UPDATE_SUMMARY_PLOTS}" == "false" ]] && cmd+=( --no-update-summary-plots )
[[ "${DS_OVERWRITE}" == "true" ]] && cmd+=( --overwrite )
[[ "${DS_DRY_RUN}" == "true" ]] && cmd+=( --dry-run )
[[ "${DS_VERBOSE}" == "true" ]] && cmd+=( --verbose )

if [[ "${DS_PARALLEL_MODE}" != "serial" ]]; then
  cmd+=(
    --dask-min-workers "${DS_DASK_MIN_WORKERS}"
    --dask-max-workers "${DS_DASK_MAX_WORKERS}"
    --dask-local-workers "${DS_DASK_LOCAL_WORKERS}"
    --dask-local-mem "${DS_DASK_LOCAL_MEM}"
    --dask-slurm-partition "${DS_SLURM_PARTITION}"
    --dask-slurm-account "${DS_SLURM_ACCOUNT}"
    --dask-slurm-cores "${DS_SLURM_CORES}"
    --dask-slurm-mem "${DS_SLURM_MEM}"
    --dask-slurm-walltime "${DS_SLURM_WALLTIME}"
    --dask-target-duration "${DS_TARGET_DURATION}"
  )
  [[ -n "${DS_SLURM_INTERFACE}" ]] && cmd+=( --dask-slurm-interface "${DS_SLURM_INTERFACE}" )
  [[ -n "${LOG_DIR:-}" ]] && cmd+=( --dask-slurm-log-dir "${LOG_DIR}" )
fi

echo "[INFO] Running: ${cmd[*]}"
"${cmd[@]}"
