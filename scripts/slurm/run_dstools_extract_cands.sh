#!/bin/bash
#SBATCH --job-name=ds_extract
#SBATCH --output=logs/dstools_extract_%j.out
#SBATCH --error=logs/dstools_extract_%j.err
#SBATCH --time=01:00:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=4G

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# -------------------- User-tunable env (with defaults) --------------------
# environment variables
USE_CONTAINER=${USE_CONTAINER:-False}
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
CRYSTALBALL_SIF="${CRYSTALBALL_SIF:-${CONTAINER_DIR:+${CONTAINER_DIR}/casacore.sif}}"

# Observation selection
export SBID="${SBID:-SB77974}"
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
export DATA_ROOT
export KIND="${KIND:-boxcar}"                 # 'boxcar' or 'variance'
export DS_MIN_SNR="${DS_MIN_SNR:-8.0}"                 # e.g. 7.0 (blank to disable)
export DS_SOURCE_ID="${DS_SOURCE_ID:-}"             # restrict to one source_id (blank to disable)

# Dask/SLURM worker sizing (used by orchestrator's --scheduler slurm)
export DS_N_WORKERS="${DS_N_WORKERS:-48}"           # total workers to scale to
export DS_CPUS=${DS_CPUS:-1}
export DS_MEM=${DS_MEM:-8GB}
export DS_WALLTIME=${DS_WALLTIME:-01:00:00}
export DS_QUEUE="${DS_QUEUE:-}"                     # e.g. 'workq' or cluster-specific
export DS_PROJECT="${DS_PROJECT:-}"                 # SLURM account/project

# Engine selection & batching (fastducc in-memory streaming vs legacy dstools)
export DS_ENGINE="${DS_ENGINE:-fastducc}"
export DS_MAX_CANDS_PER_PASS="${DS_MAX_CANDS_PER_PASS:-10}"
export DS_CHUNK_ROWS="${DS_CHUNK_ROWS:-100000}"
export DS_POL="${DS_POL:-I}"
export DS_UPDATE_SUMMARY_PLOTS="${DS_UPDATE_SUMMARY_PLOTS:-true}"

# Orchestrator knobs
export DS_BATCH_SIZE="${DS_BATCH_SIZE:-200}"
export DS_RETRIES="${DS_RETRIES:-1}"
export DS_SLEEP_BETWEEN_BATCHES="${DS_SLEEP_BETWEEN_BATCHES:-0}"
export DS_BEAM_SCOPE="${DS_BEAM_SCOPE:-union}"      # 'union' or 'strict' (will be ignored if max_snr_beam is present)
export DS_MATCH_ARCSEC="${DS_MATCH_ARCSEC:-35.0}"
export DS_MS_GLOB_TEMPLATE="${DS_MS_GLOB_TEMPLATE:-**/cracoData*%s*uvsub.ms}"
export DS_DATACOLUMN="${DS_DATACOLUMN:-data}"
export DS_PRIMARY_BEAM="${DS_PRIMARY_BEAM:-}"       # blank => no PB correction from file
export DS_NOFLAG="${DS_NOFLAG:-false}"              # 'true' to drop flags, else false
export DS_BASELINE_AVERAGE="${DS_BASELINE_AVERAGE:-true}"
export DS_MINUVDIST="${DS_MINUVDIST:-0.0}"
export DS_VERBOSE="${DS_VERBOSE:-false}"
export DS_OVERWRITE="${DS_OVERWRITE:-false}"
export DS_DRY_RUN="${DS_DRY_RUN:-false}"
export DS_CATALOGUE="${DS_CATALOGUE:-}"         # blank => auto-discover summary catalogue from data root
export DS_SCAN_SCOPE="${DS_SCAN_SCOPE:-all}"
export DS_JOB_EXTRA="${DS_JOB_EXTRA:-}"

# If prefer to pin an explicit catalogue instead of auto-discovery, set:
# export CATALOGUE="/path/to/<field>.<SBID>_obs_${KIND}_super_summary.vot"

# -------------------- Paths & logs --------------------
root="${DATA_ROOT}/${SBID}"
mkdir -p "${root}/candidates" "logs" "dask-worker-space"

# -------------------- Runtime environment for the launcher --------------------
# This should mirror the orchestrator's default --job-prologue for workers.
if [[ "${USE_CONTAINER}" == "True" && -n "${CRYSTALBALL_SIF}" ]]; then
    # container mode
    PYTHON=${CRYSTALBALL:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CRYSTALBALL_SIF} python}
else
    # venv mode
    if [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true; fi
    unset PYTHONPATH
    if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
      CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
    fi
    source "${CRYSTALBALL_ENV}/bin/activate"
    export PYTHONUNBUFFERED=1
    PYTHON=${CRYSTALBALL:-python}
fi

: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
SCRIPT=${SCRIPT:-${SCRIPT_DIR}/src/dstools/extract_ds_orchestrator.py}

# -------------------- Build orchestrator command --------------------
cmd=( ${PYTHON} -u "${SCRIPT}"
  --sbid "${SBID}"
  --data-root "${DATA_ROOT}"
  --kind "${KIND}"
  --scheduler slurm
  --n-workers "${DS_N_WORKERS}"
  --cores "${DS_CPUS}"
  --mem "${DS_MEM}"
  --walltime "${DS_WALLTIME}"
  --batch-size "${DS_BATCH_SIZE}"
  --retries "${DS_RETRIES}"
  --sleep-between-batches "${DS_SLEEP_BETWEEN_BATCHES}"
  --beam-scope "${DS_BEAM_SCOPE}"
  --scan-scope "${DS_SCAN_SCOPE}"
  --match-arcsec "${DS_MATCH_ARCSEC}"
  --ms-glob-template "${DS_MS_GLOB_TEMPLATE}"
  --datacolumn "${DS_DATACOLUMN}"
  --minuvdist "${DS_MINUVDIST}"
  --engine "${DS_ENGINE}"
  --max-cands-per-pass "${DS_MAX_CANDS_PER_PASS}"
  --chunk-rows "${DS_CHUNK_ROWS}"
  --pol "${DS_POL}"
)

# Optional flags/args
if [[ "${DS_UPDATE_SUMMARY_PLOTS}" == "false" ]]; then
  cmd+=( --no-update-summary-plots )
fi
if [[ -n "${DS_CATALOGUE:-}" ]]; then
  cmd+=( --catalogue "${DS_CATALOGUE}" )
fi
if [[ -n "${DS_MIN_SNR}" ]]; then
  cmd+=( --min-snr "${DS_MIN_SNR}" )
fi
if [[ -n "${DS_SOURCE_ID}" ]]; then
  cmd+=( --source-id "${DS_SOURCE_ID}" )
fi
if [[ -n "${DS_PRIMARY_BEAM}" ]]; then
  cmd+=( --primary-beam "${DS_PRIMARY_BEAM}" )
fi
[[ "${DS_NOFLAG}" == "true" ]] && cmd+=( --noflag )
[[ "${DS_BASELINE_AVERAGE}" == "false" ]] && cmd+=( --no-baseline-average )
[[ "${DS_VERBOSE}" == "true" ]] && cmd+=( --verbose )
[[ "${DS_OVERWRITE}" == "true" ]] && cmd+=( --overwrite )
[[ "${DS_DRY_RUN}" == "true" ]] && cmd+=( --dry-run )

# SLURM queue/account customization for Dask workers
if [[ -n "${DS_QUEUE}" ]]; then
  cmd+=( --queue "${DS_QUEUE}" )
fi
if [[ -n "${DS_PROJECT}" ]]; then
  cmd+=( --project "${DS_PROJECT}" )
fi

if [[ -n "${DS_JOB_EXTRA:-}" ]]; then
  cmd+=( "--job-extra=${DS_JOB_EXTRA}" )
fi

# Pass the *same* module/venv steps to the Dask workers via job prologue
if [[ "${USE_CONTAINER}" == "True" && -n "${CRYSTALBALL_SIF}" ]]; then
  cmd+=( --job-prologue "" )
  cmd+=( --python "apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CRYSTALBALL_SIF} python" )
else
  cmd+=( --job-prologue "unset PYTHONPATH; export PYTHONUNBUFFERED=1; source ${CRYSTALBALL_ENV}/bin/activate" )
fi

# -------------------- Run --------------------
echo "[INFO] Running: ${cmd[*]}"
"${cmd[@]}"