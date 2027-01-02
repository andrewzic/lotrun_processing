#!/bin/bash
#SBATCH --job-name=concat_ms
#SBATCH --output=logs/concat_%A_%a.out
#SBATCH --error=logs/concat_%A_%a.err
#SBATCH --time=04:00:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --array=0-36
# Optional: #SBATCH --partition=standard

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# -------- User-configurable via --export or edit defaults here --------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
OUT_ROOT="${OUT_ROOT:-${DATA_ROOT}}"
OUT_SUBDIR=${OUT_SUBDIR:-concat_beam}
PATTERN=${PATTERN:-"20??*/*beam{beam:02d}*.20????????????.avg.calB0.ms"}   # relative under data-root/SBID
PYTHON="${PYTHON:-apptainer exec --bind ${BIND_SRC:?BIND_SRC must be set}:${BIND_SRC} ${FLINT_CASA_SIF:?FLINT_CASA_SIF must be set} python3}"
: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
SCRIPT=${SCRIPT:-${SCRIPT_DIR}/src/casa/concat_ms_beams.py}
DELETE_PREVIOUS=${DELETE_PREVIOUS:-""} # set to --delete-previous to remove per-scan inputs after verified concat output
EXPECTED_SCANS=${EXPECTED_SCANS:-""}
ALLOW_PARTIAL_SCANS=${ALLOW_PARTIAL_SCANS:-""}
# ---------------------------------------------------------------------

# Resolve the beam-specific glob by formatting {beam:02d}
beam="${SLURM_ARRAY_TASK_ID}"
printf -v beam2 "%02d" "${beam}"
root="${DATA_ROOT}/${SBID}"
glob="${PATTERN//\{beam:02d\}/$beam2}"


mkdir -p logs

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} on $(hostname)"
echo "SBID=$SBID DATA_ROOT=$DATA_ROOT OUT_ROOT=$OUT_ROOT BEAM=$SLURM_ARRAY_TASK_ID"

module load apptainer

# ------------------------- EXECUTION LINE -----------------------------
extra_args=()
if [[ -n "${EXPECTED_SCANS}" ]]; then
  extra_args+=( "--expected-scans" "${EXPECTED_SCANS}" )
fi
if [[ "${ALLOW_PARTIAL_SCANS}" == "1" || "${ALLOW_PARTIAL_SCANS}" == "true" || "${ALLOW_PARTIAL_SCANS}" == "--allow-partial-scans" ]]; then
  extra_args+=( "--allow-partial-scans" )
fi
$PYTHON "$SCRIPT" --sbid "$SBID" --data-root "$DATA_ROOT" --out-root "$OUT_ROOT" --out-subdir "$OUT_SUBDIR" --pattern "${glob}" --beam "$SLURM_ARRAY_TASK_ID" ${CONCAT_OPTS:-} ${extra_args[@]+"${extra_args[@]}"} ${DELETE_PREVIOUS:+--delete-previous}
# ---------------------------------------------------------------------
