#!/bin/bash
#SBATCH --job-name=aoflagger_array
#SBATCH --output=logs/aoflagger_%A_%a.out
#SBATCH --error=logs/aoflagger_%A_%a.err
#SBATCH --time=04:00:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=12G
#SBATCH --array=0-500 #usually about 350 craco ms per obs
# Optional: set your partition/queue
# #SBATCH --partition=standard
# Optional: limit concurrency to avoid filesystem contention
# #SBATCH --array=0-99%10

set -euo pipefail
# -------------------- USER CONFIG --------------------
# Path to the list of MS files (one per line)

SBID=${SBID:-SB77974}
USER_PATH=${USER_PATH:-/scratch3/${USER:-zic006}/lotrun}
DATA_ROOT=${DATA_ROOT:-${USER_PATH}/data}
PATTERN=${PATTERN:-"20??*/*beam*.20????????????*.ms"}   # relative under data-root/SBID
SCRIPT_DIR=${SCRIPT_DIR:-${USER_PATH}/scripts/lotrun_processing}
CONTAINER_DIR=${CONTAINER_DIR:-${USER_PATH}/containers}
FLINT_AOFLAGGER_SIF=${FLINT_AOFLAGGER_SIF:-${CONTAINER_DIR}/flint-containers_aoflagger.sif}
BIND_SRC=${BIND_SRC:-${USER_PATH}}

# Path to flag.sh
#FLAG_SCRIPT=${FLAG_SCRIPT:-${SCRIPT_DIR}/flag.sh}
AOFLAGGER=${AOFLAGGER:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${FLINT_AOFLAGGER_SIF} aoflagger}

# Column to use in aoflagger ("DATA" default)
COLUMN=${COLUMN:-DATA}

# Directory that contains aoflagger strategies (expects ASKAP.lua inside)
# This must match what flag.sh expects: $script_dir/aoflagger/ASKAP.lua
export script_dir=${SCRIPT_DIR:-$PWD}

AOFLAGGER_OPTIONS="-column $COLUMN -strategy $script_dir/aoflagger/ASKAP.lua -v"

# -----------------------------------------------------

beam="${SLURM_ARRAY_TASK_ID}"
printf -v beam2 "%02d" "${beam}"

root="${DATA_ROOT}/${SBID}"

# if {beam:02d} is in the pattern, replace it with the current beam number; otherwise use the pattern as is
# This means that we can orchestrate the job to run in a per-beam mode (with {beam:02d} in the pattern) 
# or in a single-job-for-all files mode (without {beam:02d} in the pattern)
if [[ "$PATTERN" == *"{beam:02d}"* ]]; then
    # Per beam mode: replace {beam:02d} with beam2
    glob="${PATTERN//\{beam:02d\}/$beam2}"
    search_glob="${root}/${glob}"
    idx=0
else
    # All mode: use PATTERN as is
    search_glob="${root}/${PATTERN}"
    idx=${SLURM_ARRAY_TASK_ID}
fi

# Expand glob to list of MS files
shopt -s nullglob
msnames=( ${search_glob} )
shopt -u nullglob

mkdir -p logs

# if [[ ! -x "$FLAG_SCRIPT" ]]; then
#     echo "ERROR: FLAG_SCRIPT '$FLAG_SCRIPT' not found or not executable." >&2
#     exit 1
# fi

# 1) Ensure SLURM_ARRAY_TASK_ID is set
if [[ -z "${SLURM_ARRAY_TASK_ID-}" ]]; then
    echo "ERROR: SLURM_ARRAY_TASK_ID is not set. Are you running this within an sbatch array job?" >&2
    exit 1
fi

# 2) Ensure files were found
if (( ${#msnames[@]} == 0 )); then
    echo "ERROR: No MS files found for glob: ${search_glob}" >&2
    exit 1
fi

# 3) Ensure index is in range
if (( idx < 0 || idx >= ${#msnames[@]} )); then
    echo "$beam2 $PATTERN $search_glob $root "
    echo "ERROR: idx=${idx} (task ${SLURM_ARRAY_TASK_ID}) is out of range (0..$(( ${#msnames[@]} - 1 ))) for ${#msnames[@]} files." >&2
    exit 0
fi

MSFILE=${msnames[$idx]}

if [[ -z "${MSFILE:-}" ]]; then
    echo "ERROR: No entry in '$search_glob' for SLURM_ARRAY_TASK_ID=$SLURM_ARRAY_TASK_ID" >&2
    exit 1
fi

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} starting on $(hostname)"
echo "Using MS: $MSFILE"
echo "Column:   $COLUMN"
echo "script_dir: $script_dir"

#module load aoflagger
module load apptainer

# Run the flagging
${AOFLAGGER} ${AOFLAGGER_OPTIONS} "$MSFILE"

