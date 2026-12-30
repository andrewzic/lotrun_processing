#!/bin/bash
#SBATCH --job-name=wsclean_predict
#SBATCH --output=logs/wsclean_predict_%A_%a.out
#SBATCH --error=logs/wsclean_predict_%A_%a.err
#SBATCH --time=08:00:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=32G
# #SBATCH --tmp=20GB  # disabled for Virga/Petrichor (default partition has no --tmp GRES)
#SBATCH --array=0-36
# Optional: #SBATCH --partition=standard

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# ---------------------- User-configurable via --export ----------------------
SBID=${SBID:-SB82418}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
PATTERN=${PATTERN:-"*beam{beam:02d}*.avg.calB0.ms"}
MODEL_MS_PATTERN=${MODEL_MS_PATTERN:-${SOURCE_LIST_PATTERN:-"*beam{beam:02d}*.avg.calB0.ms"}}
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
: "${FLINT_WSCLEAN_SIF:?FLINT_WSCLEAN_SIF must be set via config.sh}"
CB_SUBDIR="${CB_SUBDIR:-}"
MODEL_MS_SUBDIR=${MODEL_MS_SUBDIR:-${CB_SRCLIST_SUBDIR:-"cont_combined"}}
IMG_TAG=${IMG_TAG:-"initial"}
INDEX=${INDEX:-0}
SELFCAL=${SELFCAL:-1}
CHANNELS_OUT=${CHANNELS_OUT:-4}

# Allow passing arbitrary WSClean predict options if needed
WSCLEAN_PREDICT_OPTS=${WSCLEAN_PREDICT_OPTS:-""}

# ---------------------------------------------------------------------------

mkdir -p logs

echo "Job ${SLURM_JOB_ID:-local}.${SLURM_ARRAY_TASK_ID} on $(hostname)"
echo "SBID=$SBID DATA_ROOT=$DATA_ROOT TASK_ID=$SLURM_ARRAY_TASK_ID PATTERN=$PATTERN"
echo "Container: ${FLINT_WSCLEAN_SIF}; Bind: ${BIND_SRC}"

module load apptainer

root="${DATA_ROOT}/${SBID}${CB_SUBDIR:+/${CB_SUBDIR}}"
root_model="${DATA_ROOT}/${SBID}/${MODEL_MS_SUBDIR}"

apply_ms_index_substitutions() {
  local pat="$1"
  if (( INDEX > 0 )); then
    if (( SELFCAL == 1 )); then
      pat="${pat/calB0/selfcal_${INDEX}}"
    else
      pat="${pat/calB0/calG${INDEX}}"
    fi
    pat="${pat/_averaged_cal.leakage/.selfcal_${INDEX}}"
  fi
  printf '%s' "${pat}"
}

apply_model_index_substitutions() {
  local pat="$1"
  if (( INDEX > 0 )); then
    pat="${pat/calB0/selfcal_${INDEX}}"
    pat="${pat/_averaged_cal.leakage/.selfcal_${INDEX}}"
  fi
  printf '%s' "${pat}"
}

# If PATTERN has no {beam:02d}, run in scan x beam BIGARRAY_SPEC mode (1 task = 1 MS).
# Otherwise, run in legacy beam-array mode (1 task = 1 beam, looping over scans).
if [[ "${PATTERN}" != *"{beam:02d}"* ]]; then
  glob2="$(apply_ms_index_substitutions "${PATTERN}")"
  search_glob="${root}/${glob2}"

  shopt -s nullglob
  all_ms=( ${search_glob} )
  shopt -u nullglob

  echo "Looking for MS files with glob: ${search_glob}"
  if (( ${#all_ms[@]} == 0 )); then
    echo "WARN: No MS found for SBID=${SBID} using '${search_glob}'"
    exit 1
  fi

  # Sort deterministically so every array task agrees on index order
  mapfile -t all_ms < <(printf '%s\n' "${all_ms[@]}" | LC_ALL=C sort)

  if (( SLURM_ARRAY_TASK_ID >= ${#all_ms[@]} )); then
    echo "INFO: Array index ${SLURM_ARRAY_TASK_ID} >= ${#all_ms[@]} matching MS files; nothing to do."
    exit 0
  fi

  msnames=( "${all_ms[${SLURM_ARRAY_TASK_ID}]}" )
  ms_base="$(basename "${msnames[0]}")"
  if [[ "${ms_base}" =~ beam([0-9]{2}) ]]; then
    beam2="${BASH_REMATCH[1]}"
  else
    echo "ERROR: Could not parse beam number from MS basename '${ms_base}'"
    exit 1
  fi

  echo "BIGARRAY mode: task ${SLURM_ARRAY_TASK_ID}/${#all_ms[@]} -> ${msnames[0]} (beam ${beam2})"
  model_ms_glob="$(apply_model_index_substitutions "${MODEL_MS_PATTERN//\{beam:02d\}/$beam2}")"
else
  beam="${SLURM_ARRAY_TASK_ID}"
  printf -v beam2 "%02d" "${beam}"
  glob="${PATTERN//\{beam:02d\}/$beam2}"
  glob2="$(apply_ms_index_substitutions "${glob}")"

  if (( SELFCAL == 1 )); then
    # In selfcal mode, match the model to the measurement set
    model_ms_glob="${glob2}"
  else
    model_ms_glob="$(apply_model_index_substitutions "${MODEL_MS_PATTERN//\{beam:02d\}/$beam2}")"
  fi

  search_glob="${root}/${glob2}"
  shopt -s nullglob
  msnames=( ${search_glob} )
  shopt -u nullglob

  echo "Looking for MS files with glob: ${search_glob}"
  if [[ ${#msnames[@]} -eq 0 ]]; then
    echo "WARN: No MS found for SBID=$SBID beam=${beam2} using '${search_glob}'"
    exit 1
  fi
  mapfile -t msnames < <(printf '%s\n' "${msnames[@]}" | LC_ALL=C sort)
fi

model_search_glob="${root_model}/${model_ms_glob}"

shopt -s nullglob
model_msnames=( ${model_search_glob} )
shopt -u nullglob

echo "Looking for model MS files with glob: ${model_search_glob}"
echo "Found ${#msnames[@]} MS file(s) and ${#model_msnames[@]} model MS file(s) for beam ${beam2}."

# Note: model_ms is the path to the original MS used during the imaging step.
# It does NOT store the model itself, but is used here solely to reconstruct
# the prefix (e.g. model_msname.IMG_TAG_img) of the WSClean model .fits images.
# The 'ms' variable in the loop below is the actual MS into which we are predicting the model.
# Assume there is only one model MS relevant per beam.
if [[ ${#model_msnames[@]} -eq 0 ]]; then
  echo "WARN: No model MS found for SBID=$SBID beam=${beam2} using '${model_search_glob}'"
  exit 1
fi
mapfile -t model_msnames < <(printf '%s\n' "${model_msnames[@]}" | LC_ALL=C sort)
model_msname=${model_msnames[0]}

for ms in "${msnames[@]}"; do
  outname="${model_msname%.ms}.${IMG_TAG}_img"

  echo "Predicting model -> MS=${ms}"
  echo "Using model image prefix: ${outname}"

  # Verify that the model images actually exist
  if ! ls "${outname}"-*-model.fits 1> /dev/null 2>&1; then
      echo "ERROR: Could not find any model images matching ${outname}-*-model.fits"
      echo "Make sure that wsclean imaging was run without deleting the per-channel model images."
      exit 1
  fi

  # Execute wsclean predict inside container
  echo "running:"
  echo "apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${FLINT_WSCLEAN_SIF} wsclean -predict -pol xx  -channels-out ${CHANNELS_OUT} ${WSCLEAN_PREDICT_OPTS} -name ${outname} ${ms}"
  apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_WSCLEAN_SIF}" wsclean -predict -pol xx -channels-out "${CHANNELS_OUT}" ${WSCLEAN_PREDICT_OPTS} -name "${outname}" "${ms}"
done
