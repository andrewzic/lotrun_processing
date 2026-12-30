#!/bin/bash
#SBATCH --job-name=contcopy
#SBATCH --output=logs/contcopy_%A_%a.out
#SBATCH --error=logs/contcopy_%A_%a.err
#SBATCH --time=00:15:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=2G

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"
# -------------------- USER CONFIG --------------------
# Path to the list of MS files (one per line)

SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
CONT_IMAGES_SUBDIR=${CONT_IMAGES_SUBDIR:-continuum_images}
CONT_SRC_SUBDIR=${CONT_SRC_SUBDIR:-}

# -----------------------------------------------------

src_root="${DATA_ROOT}/${SBID}"

dst_dir="${src_root}/${CONT_IMAGES_SUBDIR}"
mkdir -p "${dst_dir}"

shopt -s nullglob

if [[ -n "${SLURM_ARRAY_TASK_ID:-}" ]]; then
    beams=("${SLURM_ARRAY_TASK_ID}")
else
    beams=({0..35})
fi

for beam in "${beams[@]}"; do
    printf -v beam2 "%02d" "$((10#${beam}))"

    # Gather all candidate selfcal images for this beam
    if [[ -n "${CONT_SRC_SUBDIR}" ]]; then
        candidates=(
            "${src_root}/${CONT_SRC_SUBDIR}"/*"beam${beam2}"*selfcal_*_img-MFS-image.fits
            "${src_root}/${CONT_SRC_SUBDIR}"/*"beam${beam2}"*calG*_img-MFS-image.fits
        )
    else
        candidates=(
            "${src_root}"/cont_combined/*"beam${beam2}"*selfcal_*_img-MFS-image.fits
            "${src_root}"/cont_combined/*"beam${beam2}"*calG*_img-MFS-image.fits
            "${src_root}"/continuum_visibilities/*"beam${beam2}"*selfcal_*_img-MFS-image.fits
            "${src_root}"/*"beam${beam2}"*selfcal_*_img-MFS-image.fits
        )
    fi

   if (( ${#candidates[@]} == 0 )); then
        echo "Beam ${beam2}: no selfcal images found, skipping."
        continue
    fi

    # Track the highest selfcal iteration (second number) and file path
    max_iter=-1
    best_file=""

    for f in "${candidates[@]}"; do
        # Match ...selfcal_X.selfcal_Y_img-MFS-image.fits or ...calGX.selfcal_Y_img-MFS-image.fits
        if [[ $(basename -- "$f") =~ (selfcal_|calG)([0-9]+)\.selfcal_([0-9]+)_img-MFS-image\.fits$ ]]; then
            iter2="${BASH_REMATCH[3]}"
            # Prefer the highest Y; if tie, optionally prefer highest X
            if (( iter2 > max_iter )); then
                max_iter="$iter2"
                best_file="$f"
            elif (( iter2 == max_iter )); then
                # Optional tie-breaker on the first number if needed
                iter1="${BASH_REMATCH[2]}"
                if [[ -n "${best_file}" ]] && [[ $(basename -- "$best_file") =~ (selfcal_|calG)([0-9]+)\.selfcal_([0-9]+)_img-MFS-image\.fits$ ]]; then
                    best_iter1="${BASH_REMATCH[2]}"
                    if (( iter1 > best_iter1 )); then
                        best_file="$f"
                    fi
                fi
            fi
        fi
    done

    if [[ -z "${best_file}" ]]; then
        echo "Beam ${beam2}: no matching selfcal_*.*_img-MFS-image.fits after parsing, skipping."
        continue
    fi

    base="$(basename -- "${best_file}")"
    dst_file="${dst_dir}/${base}"
    tmp_file="${dst_dir}/.${base}.tmp.$$"
    echo "Beam ${beam2}: copying ${base}"
    cp -f -- "${best_file}" "${tmp_file}" && mv -f -- "${tmp_file}" "${dst_file}"
done

shopt -u nullglob
echo "Done copying continuum images to ${dst_dir}"
