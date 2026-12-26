#!/bin/bash
#SBATCH --job-name=importuvfits_array
#SBATCH --output=logs/importuvfits_%A_%a.out
#SBATCH --error=logs/importuvfits_%A_%a.err
#SBATCH --time=00:10:00
#SBATCH --cpus-per-task=2
#SBATCH --mem=4G
#SBATCH --array=0-500
# Optional: set your partition/queue
# #SBATCH --partition=standard
# #SBATCH --array=0-500%10

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# -------------------- USER CONFIG --------------------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
UVFITS_PATTERN=${UVFITS_PATTERN:-"20??*/*beam*.20????????????*.uvfits"}
IMPORT_SCRIPT=${IMPORT_SCRIPT:-${PWD}/import_array.py}
CLOBBER=${CLOBBER:-"False"}
FLINT_CASA_SIF="${FLINT_CASA_SIF:-${CASA_SIF:?FLINT_CASA_SIF must be set via config.sh}}"
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
PYTHON=${PYTHON:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${FLINT_CASA_SIF} python3}
# -----------------------------------------------------

root="${DATA_ROOT}/${SBID}"
search_glob="${root}/${UVFITS_PATTERN}"

echo $SBID
echo $DATA_ROOT
echo $root

mkdir -p logs

shopt -s nullglob
uvfits=( ${search_glob} )
shopt -u nullglob

if [[ ! -d "${root}" ]]; then
    echo "ERROR: Data root '${root}' not found." >&2
    exit 1
fi

if [[ ! -f "${IMPORT_SCRIPT}" ]]; then
    echo "ERROR: IMPORT_SCRIPT '${IMPORT_SCRIPT}' not found." >&2
    exit 1
fi

if [[ ${#uvfits[@]} -eq 0 ]]; then
    echo "ERROR: No .uvfits files matched pattern: '${search_glob}'" >&2
    exit 1
fi

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} starting on $(hostname)"
echo "SBID:          ${SBID}"
echo "Data root:     ${root}"
echo "Pattern:       ${UVFITS_PATTERN}"
echo "Files found:   ${#uvfits[@]}"
echo "Import script: ${IMPORT_SCRIPT}"
echo "Array index:   ${SLURM_ARRAY_TASK_ID}"
echo "Clobber:       ${CLOBBER}"

if (( SLURM_ARRAY_TASK_ID >= ${#uvfits[@]} )); then
    echo "Index ${SLURM_ARRAY_TASK_ID} out of range for ${#uvfits[@]} files - skipping."
    exit 0
fi

module load apptainer

clobber_args=()
if [[ "${CLOBBER}" == "True" || "${CLOBBER}" == "1" ]]; then
    clobber_args+=( "--clobber" )
fi

$PYTHON "${IMPORT_SCRIPT}" -i "${SLURM_ARRAY_TASK_ID}" -f "${uvfits[@]}" "${clobber_args[@]}"

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} completed."
