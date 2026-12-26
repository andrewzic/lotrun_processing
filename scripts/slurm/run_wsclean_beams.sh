#!/bin/bash
#SBATCH --job-name=wsclean_ms
#SBATCH --output=logs/wsclean_%A_%a.out
#SBATCH --error=logs/wsclean_%A_%a.err
#SBATCH --time=03:00:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=32G
#SBATCH --array=0-36
# Optional: #SBATCH --partition=standard

set -euo pipefail
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# -------------------- User-configurable via --export --------------------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
PATTERN=${PATTERN:-"*beam{beam:02d}*.avg.calB0.ms"}   # relative under data-root/SBID
: "${FLINT_WSCLEAN_SIF:?FLINT_WSCLEAN_SIF must be set via config.sh}"
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
# You can override WSCLEAN_OPTS to tune imaging parameters:
WSCLEAN_OPTS=${WSCLEAN_OPTS:-"-save-source-list -mgain 0.8 -multiscale -multiscale-scale-bias 0.8 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 856 856 -auto-threshold 3 -auto-mask 8 -join-channels -channels-out 2 -fit-spectral-pol 1"}
FITS_MASK_TAG=${FITS_MASK_TAG:-}
IMG_TAG=${IMG_TAG:-"initial"}
INDEX=${INDEX:-0}
USE_SELFCAL_0=${USE_SELFCAL_0:-0}
DELETE_TEMP_IMGS=${DELETE_TEMP_IMGS:-1}
KEEP_RESIDUALS=${KEEP_RESIDUALS:-0}
KEEP_DIRTY=${KEEP_DIRTY:-0}
KEEP_PSF=${KEEP_PSF:-0}

# -----------------------------------------------------------------------

mkdir -p logs

echo "Job ${SLURM_JOB_ID}.${SLURM_ARRAY_TASK_ID} on $(hostname)"
echo "SBID=$SBID DATA_ROOT=$DATA_ROOT BEAM=$SLURM_ARRAY_TASK_ID PATTERN=$PATTERN"
echo "Container: ${FLINT_WSCLEAN_SIF}; Bind: ${BIND_SRC}"

module load apptainer

# Resolve the beam-specific glob by formatting {beam:02d}
beam="${SLURM_ARRAY_TASK_ID}"
printf -v beam2 "%02d" "${beam}"
root="${DATA_ROOT}/${SBID}"
glob="${PATTERN//\{beam:02d\}/$beam2}"
if (( INDEX > 0 )) || [[ "${USE_SELFCAL_0}" == "1" ]]; then
    glob2="${glob/calB0/selfcal_${INDEX}}"
    glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}" #catch all for continuum
else
    glob2="${glob}"
fi
search_glob="${root}/${glob2}"

# Expand glob to list of MS files for this beam
shopt -s nullglob
msnames=( ${search_glob} )
shopt -u nullglob

if [[ ${#msnames[@]} -eq 0 ]]; then
    echo "WARN: No MS found for SBID=$SBID beam=${beam2} using pattern '${search_glob}'"
    exit 1
fi

if [[ -n "${FITS_MASK_TAG}" ]]; then
    
    mask_glob="${PATTERN//\{beam:02d\}/$beam2}"
    mask_index="${FITS_MASK_INDEX:-$(( INDEX > 1 ? INDEX - 1 : 0 ))}"
    if (( mask_index > 0 )) || [[ "${USE_SELFCAL_0}" == "1" ]]; then
	mask_glob2="${mask_glob/calB0/selfcal_${mask_index}}"
    mask_glob2="${mask_glob2/_averaged_cal.leakage/.selfcal_${mask_index}}" #catch all for continuum
    else
	mask_glob2="${mask_glob}"
    fi
    
    mask_search_glob="${root}/${mask_glob2}"
    echo "will search for fits mask using $mask_search_glob"
    shopt -s nullglob
    mask_msnames=( ${mask_search_glob} )
    shopt -u nullglob
    echo "found ${#mask_msnames[@]} masks"
fi
# Run WSClean for each MS found for this beam

for i in "${!msnames[@]}"
do
    msname=${msnames[$i]}
    echo "found msname=$msname"

    flag_file="$(dirname "${msname}")/beam${beam2}_selfcal_failed.flag"
    if [[ -f "${flag_file}" && "${IGNORE_QC_FAIL:-0}" != "1" ]]; then
        echo "=========================================================="
        echo "Bypassing WSClean for beam ${beam2} (Selfcal failure detected)"
        echo "=========================================================="
        
        # Read the last successful iteration variables from the flag file
        LAST_SUCCESSFUL_INDEX=$(grep 'LAST_SUCCESSFUL_INDEX=' "${flag_file}" | cut -d= -f2)
        LAST_SUCCESSFUL_TAG=$(grep 'LAST_SUCCESSFUL_TAG=' "${flag_file}" | cut -d= -f2)
        
        outname="${msname%.ms}.${IMG_TAG}_img"
        
        # Construct the last successful MS / image prefix
        if (( LAST_SUCCESSFUL_INDEX > 0 )) || [[ "${USE_SELFCAL_0}" == "1" ]]; then
            last_msname="${msname/selfcal_${INDEX}/selfcal_${LAST_SUCCESSFUL_INDEX}}"
        else
            if [[ "${PATTERN}" == *"_averaged_cal.leakage"* ]]; then
                last_msname="${msname/\.selfcal_${INDEX}/_averaged_cal.leakage}"
            else
                last_msname="${msname/selfcal_${INDEX}/calB0}"
            fi
        fi
        last_outname="${last_msname%.ms}.${LAST_SUCCESSFUL_TAG}_img"
        
        echo "Last successful image prefix: ${last_outname}"
        echo "Target image prefix: ${outname}"
        
        # Link all FITS files from the last successful stage to the current stage
        shopt -s nullglob
        last_fits=( "${last_outname}"*.fits )
        shopt -u nullglob
        
        if (( ${#last_fits[@]} == 0 )); then
            echo "WARN: No successful FITS files found to link!"
        else
            echo "Linking ${#last_fits[@]} FITS files..."
            for f in "${last_fits[@]}"; do
                suffix="${f#${last_outname}}"
                target_fits="${outname}${suffix}"
                echo "ln -sf ${f} ${target_fits}"
                ln -sf "${f}" "${target_fits}"
            done
        fi
        continue
    fi
    if [[ -n "${FITS_MASK_TAG}" ]]; then    
	mask_msname=${mask_msnames[$i]}
	FITS_MASK="${mask_msname%.ms}.${FITS_MASK_TAG}_img-MFS-image.mask.fits"
	
	# If we are ignoring selfcal failure, the expected mask from the previous bypassed round is missing.
	# Symlink the last successful mask to the expected path.
	if [[ ! -f "${FITS_MASK}" && -f "${flag_file}" ]]; then
	    echo "Selfcal failed previously, so expected mask ${FITS_MASK} is missing."
	    LAST_SUCCESSFUL_INDEX=$(grep 'LAST_SUCCESSFUL_INDEX=' "${flag_file}" | cut -d= -f2)
	    LAST_SUCCESSFUL_TAG=$(grep 'LAST_SUCCESSFUL_TAG=' "${flag_file}" | cut -d= -f2)
	    
	    if (( LAST_SUCCESSFUL_INDEX > 0 )) || [[ "${USE_SELFCAL_0}" == "1" ]]; then
	        last_mask_msname="${mask_msname/selfcal_$((INDEX-1))/selfcal_${LAST_SUCCESSFUL_INDEX}}"
	    else
	        if [[ "${PATTERN}" == *"_averaged_cal.leakage"* ]]; then
	            last_mask_msname="${mask_msname/\.selfcal_$((INDEX-1))/_averaged_cal.leakage}"
	        else
	            last_mask_msname="${mask_msname/selfcal_$((INDEX-1))/calB0}"
	        fi
	    fi
	    
	    LAST_FITS_MASK="${last_mask_msname%.ms}.${LAST_SUCCESSFUL_TAG}_img-MFS-image.mask.fits"
	    if [[ -f "${LAST_FITS_MASK}" ]]; then
	        echo "Symlinking last successful mask ${LAST_FITS_MASK} -> ${FITS_MASK}"
	        ln -sf "${LAST_FITS_MASK}" "${FITS_MASK}"
	    else
	        echo "WARN: Last successful mask ${LAST_FITS_MASK} also does not exist!"
	    fi
	fi

	echo "using $FITS_MASK as fits mask"
	if [ ! -f ${FITS_MASK} ]; then
	    echo "fits mask ${FITS_MASK} does not exist. exiting."
	    exit 1
	fi
	NEW_WSCLEAN_OPTS="${WSCLEAN_OPTS} -fits-mask ${FITS_MASK}"
    else
	NEW_WSCLEAN_OPTS="${WSCLEAN_OPTS}"
    fi

    # Ensure memory usage is bounded so WSClean does not exceed Slurm cgroup limits
    if [[ "${NEW_WSCLEAN_OPTS}" != *"-abs-mem"* && "${NEW_WSCLEAN_OPTS}" != *"-mem"* ]]; then
        # Default to 80% of the Slurm allocation (SLURM_MEM_PER_NODE is in MB)
        abs_mem="${WSCLEAN_ABS_MEM:-}"
        if [[ -z "${abs_mem}" ]]; then
            if (( ${SLURM_MEM_PER_NODE:-0} > 0 )); then
                abs_mem=$(( SLURM_MEM_PER_NODE * 8 / 10 / 1024 ))
                (( abs_mem >= 1 )) || abs_mem=1
            else
                abs_mem=42
            fi
        fi
        NEW_WSCLEAN_OPTS="-abs-mem ${abs_mem} ${NEW_WSCLEAN_OPTS}"
    fi
    outname="${msname%.ms}.${IMG_TAG}_img"
    echo "outname is $outname"
    echo "Running WSClean: MS=${msname} -> name=${outname}"
    echo "apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${FLINT_WSCLEAN_SIF} wsclean -name ${outname} ${NEW_WSCLEAN_OPTS} ${msname}"
    apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_WSCLEAN_SIF}" wsclean -name "${outname}" ${NEW_WSCLEAN_OPTS} "${msname}" 2>&1 | tee "${outname}.wsclean.log"
    if (( DELETE_TEMP_IMGS == 1 )); then
        if (( KEEP_DIRTY == 0 )); then
            rm -rf "${outname}"*-00*-dirty.fits
            rm -rf "${outname}-MFS-dirty.fits"
        fi
        if (( KEEP_PSF == 0 )); then
            rm -rf "${outname}"*-00*-psf.fits
            rm -rf "${outname}-MFS-psf.fits"
        fi
	    rm -rf "${outname}"*-00*-image.fits
        if (( KEEP_RESIDUALS == 0 )); then
	    	rm -rf "${outname}"*-00*-residual.fits
	    	rm -rf "${outname}-MFS-residual.fits"
        fi
    fi
    #rm -rf "${outname}-MFS-model.fits"
done

# for msname in "${msnames[@]}"; do

	   
#     fi    

# done
