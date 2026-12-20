#!/bin/bash
#SBATCH --job-name=apply_cont_selfcal
#SBATCH --output=logs/apply_cont_selfcal_%A_%a.out
#SBATCH --error=logs/apply_cont_selfcal_%A_%a.err
#SBATCH --time=00:45:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=8G
#SBATCH --array=0-35

set -euo pipefail

export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

module load apptainer

# -------- User-configurable via --export --------
SBID=${SBID:-SB82418}
DATA_ROOT=${DATA_ROOT:-${USER_PATH:-/fred/oz451}/${USER}/data}
PATTERN=${PATTERN:-"20????????????/*beam{beam:02d}*.20????????????.calB0.ms"}
SOURCE_CAL_DIR=${SOURCE_CAL_DIR:-"continuum_visibilities/caltables"}
OUTPUT_CAL_DIR=${OUTPUT_CAL_DIR:-"caltables_from_continuum"}
INDEX=${INDEX:-1}
OUTPUT_SUFFIX=${OUTPUT_SUFFIX:-"calG${INDEX}"}
APPLYMODE=${APPLYMODE:-"calflag"}
TIME_INTERP=${TIME_INTERP:-"linear"}
FREQ_INTERP=${FREQ_INTERP:-"nearest"}
INTERP=${INTERP:-"${TIME_INTERP},${FREQ_INTERP}"}
SCRIPT_DIR=${SCRIPT_DIR:-${USER_PATH:-/fred/oz451}/${USER}/scripts/lotrun_processing}
SCRIPT=${SCRIPT:-${SCRIPT_DIR}/src/casa/adapt_continuum_caltables.py}
DELETE_PREVIOUS=${DELETE_PREVIOUS:-""}
FLINT_CASA_SIF=${FLINT_CASA_SIF:-${CASA_SIF:-${USER_PATH:-/fred/oz451}/${USER}/containers/flint-containers_casa.sif}}
BIND_SRC=${BIND_SRC:-${USER_PATH:-/fred/oz451}}
# ------------------------------------------------

mkdir -p logs

beam="${SLURM_ARRAY_TASK_ID:-0}"
echo "Job ${SLURM_JOB_ID:-LOCAL}.${beam} on $(hostname)"
echo "SBID=${SBID} DATA_ROOT=${DATA_ROOT} BEAM=${beam}"
echo "SOURCE_CAL_DIR=${SOURCE_CAL_DIR} OUTPUT_CAL_DIR=${OUTPUT_CAL_DIR} INDEX=${INDEX}"
echo "Container: ${FLINT_CASA_SIF}; Bind: ${BIND_SRC}"

cmd=(
  apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_CASA_SIF}"
  python3 "${SCRIPT}"
  --sbid "${SBID}"
  --data-root "${DATA_ROOT}"
  --pattern "${PATTERN}"
  --source-cal-dir "${SOURCE_CAL_DIR}"
  --output-cal-dir "${OUTPUT_CAL_DIR}"
  --beam "${beam}"
  --index "${INDEX}"
  --output-suffix "${OUTPUT_SUFFIX}"
  --applymode "${APPLYMODE}"
  --interp "${INTERP}"
)

if [[ -n "${DELETE_PREVIOUS}" ]]; then
  cmd+=( "--delete-previous" )
fi

"${cmd[@]}"
