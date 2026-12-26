#!/bin/bash
#SBATCH --job-name=applycal_ms
#SBATCH --output=logs/applycal_%A_%a.out
#SBATCH --error=logs/applycal_%A_%a.err
#SBATCH --time=01:00:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=1G
#SBATCH --array=0-36

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

module load apptainer

# -------- User-configurable via --export or edit defaults here --------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
PATTERN=${PATTERN:-"*beam{beam:02d}*.avg.ms"}
CAL_DIR=${CAL_DIR:-CRACO-Calibration-Tables-${SBID}}
EXTENSION=${EXTENSION:-"G*"}  # e.g. "B0", "G5" etc. Use a wildcard like "G*" to automatically select the 
# highest numbered Gaintable extension available for each beam (e.g. if G1, G2, G3 are present, it will apply G3). 
# Default is "B0" which applies the initial calibration table without selfcal solutions.
: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
SCRIPT=${SCRIPT:-${SCRIPT_DIR}/src/casa/applycal_ms_beams.py}
DELETE_PREVIOUS=${DELETE_PREVIOUS:-""} #set to --delete-previous if you want to delete previous gen
# Apptainer CASA container (flint-containers_casa) default runner:
CASA_SIF="${CASA_SIF:-${FLINT_CASA_SIF:?FLINT_CASA_SIF or CASA_SIF must be set via config.sh}}"
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
PYTHON=${PYTHON:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CASA_SIF} python3}
# ---------------------------------------------------------------------

mkdir -p logs

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} on $(hostname)"
echo "SBID=$SBID DATA_ROOT=$DATA_ROOT CAL_DIR=$CAL_DIR BEAM=$SLURM_ARRAY_TASK_ID PATTERN=$PATTERN"
echo "Container: ${CASA_SIF}; Bind: ${BIND_SRC}"

# Execute inside the CASA container
# If PATTERN has no {beam:02d}, run in BIGARRAY_SPEC mode (1 task = 1 MS).
if [[ "${PATTERN}" != *"{beam:02d}"* ]]; then
    search_glob="${DATA_ROOT}/${SBID}/${PATTERN}"
    shopt -s nullglob
    msnames=( ${search_glob} )
    shopt -u nullglob
    if (( ${#msnames[@]} == 0 )); then
        echo "WARN: No MS found for SBID=${SBID} using pattern '${search_glob}'"
        exit 0
    fi
    if (( SLURM_ARRAY_TASK_ID >= ${#msnames[@]} )); then
        echo "WARN: Array index ${SLURM_ARRAY_TASK_ID} >= ${#msnames[@]} matching MS files; nothing to do."
        exit 0
    fi
    MSFILE="${msnames[${SLURM_ARRAY_TASK_ID}]}"
    echo "BIGARRAY mode: task ${SLURM_ARRAY_TASK_ID}/${#msnames[@]} -> ${MSFILE}"
    $PYTHON "$SCRIPT" --sbid "$SBID" --data-root "$DATA_ROOT" --ms "$MSFILE" --cal-dir "$CAL_DIR" --extension "${EXTENSION}" ${DELETE_PREVIOUS:+--delete-previous}
else
    $PYTHON "$SCRIPT" --sbid "$SBID" --data-root "$DATA_ROOT" --pattern "$PATTERN" --cal-dir "$CAL_DIR" --extension "${EXTENSION}" --beam "$SLURM_ARRAY_TASK_ID" ${DELETE_PREVIOUS:+--delete-previous}
fi
