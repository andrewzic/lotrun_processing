#!/bin/bash
#SBATCH --job-name=uvsub_ms
#SBATCH --output=logs/uvsub_%A_%a.out
#SBATCH --error=logs/uvsub_%A_%a.err
#SBATCH --time=06:00:00
#SBATCH --cpus-per-task=8
#SBATCH --mem=12G
#SBATCH --array=0-36
# Optional: #SBATCH --partition=standard

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# ---------------------- User-configurable via --export ----------------------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
EXTENSION=${EXTENSION:-"B0"}
PATTERN=${PATTERN:-"*beam{beam:02d}*.avg.cal${EXTENSION}.ms"}  # relative under data-root/SBID
FLINT_CASA_SIF="${FLINT_CASA_SIF:-${CASA_SIF:?FLINT_CASA_SIF must be set via config.sh}}"
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
SCRIPT=${SCRIPT:-${SCRIPT_DIR}/src/casa/uvsub_ms_beams.py}

# uvsub parameters (override per submission as needed)
OUT_PREFIX=${OUT_PREFIX:-"uvsub"}
INDEX=${INDEX:-1}
SELFCAL=${SELFCAL:-1}
DELETE_PREVIOUS=${DELETE_PREVIOUS:-""} # set to --delete-previous to remove input MS after validated uvsub output
# ---------------------------------------------------------------------------

module load apptainer


# Format pattern and discover MS files
root="${DATA_ROOT}/${SBID}"
if [[ "${PATTERN}" != *"{beam:02d}"* ]]; then
    # BIGARRAY_SPEC mode (1 task = 1 MS across all beams/scans).
    # Build the task list from the union of pending inputs and already-produced outputs,
    # normalised to canonical input paths, so concurrent --delete-previous removals in
    # earlier tasks cannot shrink or shift indices for later array tasks.
    glob="${PATTERN}"
    if (( SELFCAL == 1 )); then
        if (( INDEX > 0 )); then
            glob2="${glob/calB0/selfcal_${INDEX}}"
            glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}"
        else
            glob2="${glob}"
        fi
    else
        if (( INDEX > 0 )); then
            glob2="${glob/calB0/calG${INDEX}}"
            glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}"
        else
            glob2="${glob}"
        fi
    fi
    search_glob="${root}/${glob2}"
    out_glob2="${glob2%.ms}.${OUT_PREFIX}.ms"
    out_search_glob="${root}/${out_glob2}"

    shopt -s nullglob
    input_ms=( ${search_glob} )
    output_ms=( ${out_search_glob} )
    shopt -u nullglob

    raw_targets=()
    for p in ${input_ms[@]+"${input_ms[@]}"} ${output_ms[@]+"${output_ms[@]}"}; do
        if [[ "${p}" == *".${OUT_PREFIX}.ms" ]]; then
            raw_targets+=( "${p%.${OUT_PREFIX}.ms}.ms" )
        else
            raw_targets+=( "${p}" )
        fi
    done

    if (( ${#raw_targets[@]} == 0 )); then
        echo "WARN: No MS found for SBID=$SBID using '${search_glob}' (or outputs '${out_search_glob}')"
        exit 0
    fi
    mapfile -t all_ms < <(printf '%s\n' "${raw_targets[@]}" | LC_ALL=C sort -u)

    if (( SLURM_ARRAY_TASK_ID >= ${#all_ms[@]} )); then
        echo "INFO: Array index ${SLURM_ARRAY_TASK_ID} >= ${#all_ms[@]} matching MS target(s); nothing to do."
        exit 0
    fi

    target_ms="${all_ms[${SLURM_ARRAY_TASK_ID}]}"
    target_out_ms="${target_ms%.ms}.${OUT_PREFIX}.ms"
    if [[ ! -d "${target_ms}" ]]; then
        if [[ -d "${target_out_ms}" ]]; then
            echo "INFO: Input MS already removed and output exists (${target_out_ms}); skipping task ${SLURM_ARRAY_TASK_ID}."
            exit 0
        fi
        echo "ERROR: Target MS '${target_ms}' does not exist and expected output '${target_out_ms}' is missing." >&2
        exit 1
    fi

    msnames=( "${target_ms}" )
    echo "BIGARRAY mode: task ${SLURM_ARRAY_TASK_ID}/${#all_ms[@]} -> ${msnames[0]}"
else
    # Beam-array mode (1 task = 1 beam, loops over matching MS files for that beam)
    beam="${SLURM_ARRAY_TASK_ID}"
    printf -v beam2 "%02d" "${beam}"
    glob="${PATTERN//\{beam:02d\}/$beam2}"
    if (( SELFCAL == 1 )); then
        if (( INDEX > 0 )); then
            glob2="${glob/calB0/selfcal_${INDEX}}"
            glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}" #catch all for continuum
        else
            glob2="${glob}"
        fi
    else
        if (( INDEX > 0 )); then
            glob2="${glob/calB0/calG${INDEX}}"
            glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}" #catch all for continuum
        else
            glob2="${glob}"
        fi
    fi
    search_glob="${root}/${glob2}"
    shopt -s nullglob
    msnames=( ${search_glob} )
    shopt -u nullglob
    if [[ ${#msnames[@]} -eq 0 ]]; then
        echo "WARN: No MS found for SBID=$SBID beam=${beam2} using '${search_glob}'"
        exit 0
    fi
    mapfile -t msnames < <(printf '%s\n' "${msnames[@]}" | LC_ALL=C sort)
fi

for ms in "${msnames[@]}"
do
    echo "uvsub on: ${ms}"
    cmd=(
        apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_CASA_SIF}"
        python3 "${SCRIPT}" --ms "${ms}" --index "${INDEX}" --out-prefix "${OUT_PREFIX}"
    )
    if [[ -n "${DELETE_PREVIOUS}" ]]; then
        cmd+=( "--delete-previous" )
    fi
    "${cmd[@]}"
done
  
