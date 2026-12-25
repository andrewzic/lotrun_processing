#!/bin/bash
#SBATCH --job-name=retro_racs_cal
#SBATCH --output=logs/retro_racs_cal_%A_%a.out
#SBATCH --error=logs/retro_racs_cal_%A_%a.err
#SBATCH --time=02:00:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=16G
#SBATCH --array=0-35%6

set -euo pipefail

# ---------------------- User-configurable via --export ----------------------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
: "${CONTAINER_DIR:?CONTAINER_DIR must be set via config.sh}"
FLINT_CASA_SIF=${FLINT_CASA_SIF:-${CONTAINER_DIR}/flint-containers_casa.sif}
FLINT_WSCLEAN_SIF=${FLINT_WSCLEAN_SIF:-${CONTAINER_DIR}/flint-containers_wsclean.sif}
FLINT_CALIBRATE_SIF=${FLINT_CALIBRATE_SIF:-${CONTAINER_DIR}/flint-containers_calibrate.sif}
SKYMODEL_SCRIPT=${SKYMODEL_SCRIPT:-${SCRIPT_DIR}/src/skymodel/skymodel_predict.py}
RETRO_CAL_SCRIPT=${RETRO_CAL_SCRIPT:-${SCRIPT_DIR}/src/casa/retro_racs_cal.py}

# RACS-low 3 component catalogue defaults
SKYMODEL_CATALOGUE_PATH=${SKYMODEL_CATALOGUE_PATH:-"${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits"}
SKYMODEL_CATALOGUE_FREQ=${SKYMODEL_CATALOGUE_FREQ:-"943491000.0"}
SKYMODEL_CATALOGUE_RA_COL=${SKYMODEL_CATALOGUE_RA_COL:-"RA"}
SKYMODEL_CATALOGUE_DEC_COL=${SKYMODEL_CATALOGUE_DEC_COL:-"DEC"}
SKYMODEL_CATALOGUE_RADEC_UNIT=${SKYMODEL_CATALOGUE_RADEC_UNIT:-"deg"}
SKYMODEL_CATALOGUE_FLUX_COL=${SKYMODEL_CATALOGUE_FLUX_COL:-"Total_flux"}
SKYMODEL_CATALOGUE_FLUX_UNIT=${SKYMODEL_CATALOGUE_FLUX_UNIT:-"Jy"}
SKYMODEL_CATALOGUE_NAME_COL=${SKYMODEL_CATALOGUE_NAME_COL:-"Gaussian_ID"}
SKYMODEL_CATALOGUE_MAJ_COL=${SKYMODEL_CATALOGUE_MAJ_COL:-"DC_Maj"}
SKYMODEL_CATALOGUE_MIN_COL=${SKYMODEL_CATALOGUE_MIN_COL:-"DC_Min"}
SKYMODEL_CATALOGUE_PA_COL=${SKYMODEL_CATALOGUE_PA_COL:-"DC_PA"}
SKYMODEL_CATALOGUE_SHAPE_UNIT=${SKYMODEL_CATALOGUE_SHAPE_UNIT:-"deg"}
SKYMODEL_CATALOGUE_SIZES_DECONVOLVED=${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED:-"true"}
SKYMODEL_HOLOFILE=${SKYMODEL_HOLOFILE:-"auto"}
SKYMODEL_HOLOGRAPHY_TAPER=${SKYMODEL_HOLOGRAPHY_TAPER:-"true"}
SKYMODEL_ROTATE_PA=${SKYMODEL_ROTATE_PA:-"true"}
SKYMODEL_ASSUMED_ALPHA=${SKYMODEL_ASSUMED_ALPHA:-"-0.83"}
SKYMODEL_ASSUMED_BETA=${SKYMODEL_ASSUMED_BETA:-"0.0"}
SKYMODEL_FLUX_CUTOFF=${SKYMODEL_FLUX_CUTOFF:-"0.02"}
SKYMODEL_FWHM_SCALE_CUTOFF=${SKYMODEL_FWHM_SCALE_CUTOFF:-"1.0"}
SKYMODEL_PREDICT_MODE=${SKYMODEL_PREDICT_MODE:-"auto"}

# Retrospective gaincal / applycal options
RETRO_RACS_SOLINT=${RETRO_RACS_SOLINT:-"inf"}
RETRO_RACS_COMBINE=${RETRO_RACS_COMBINE:-"scan"}
RETRO_RACS_MINSNR=${RETRO_RACS_MINSNR:-"0.0"}
RETRO_RACS_UVRANGE=${RETRO_RACS_UVRANGE:-">200m"}
RETRO_RACS_APPLYMODE=${RETRO_RACS_APPLYMODE:-"calonly"}
RETRO_RACS_REIMAGE_CONT=${RETRO_RACS_REIMAGE_CONT:-"1"}
RETRO_RACS_WSCLEAN_OPTS=${RETRO_RACS_WSCLEAN_OPTS:-"-abs-mem 12 -data-column DATA -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 4.0 -join-channels -channels-out 4 -fit-spectral-pol 3"}
FORCE_RETRO_RACS=${FORCE_RETRO_RACS:-"0"}
# ---------------------------------------------------------------------------

export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-4}"
export NUMBA_NUM_THREADS="${SLURM_CPUS_PER_TASK:-4}"

if [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then
  module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true
fi
module load apptainer

unset PYTHONPATH
if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
  CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
fi
source "${CRYSTALBALL_ENV}/bin/activate"

mkdir -p logs

beam="${SLURM_ARRAY_TASK_ID:-0}"
printf -v beam2 "%02d" "${beam}"
obs_root="${DATA_ROOT}/${SBID}"
cont_dir="${obs_root}/cont_combined"
native_dir="${obs_root}/native_combined"
cont_img_dir="${obs_root}/continuum_images"
marker_file="${native_dir}/.beam${beam2}_racs_cal_done"

if [[ -f "${marker_file}" && "${FORCE_RETRO_RACS}" != "1" ]]; then
  echo "INFO: Retrospective RACS-cal already completed for ${SBID} beam ${beam2} (${marker_file}). Skipping."
  exit 0
fi

# 1) Auto-discover highest-numbered final 10s selfcal MS for this beam
shopt -s nullglob
cont_candidates=( "${cont_dir}"/*beam"${beam2}".avg.selfcal_[0-9]*.ms )
shopt -u nullglob

best_idx=-1
cont_ms=""
for f in "${cont_candidates[@]}"; do
  base="$(basename "${f}")"
  if [[ "${base}" =~ \.avg\.selfcal_([0-9]+)\.ms$ ]]; then
    idx="${BASH_REMATCH[1]}"
    if (( idx > best_idx )); then
      best_idx="${idx}"
      cont_ms="${f}"
    fi
  fi
done

if [[ -z "${cont_ms}" ]]; then
  echo "ERROR: No final 10s selfcal MS found in ${cont_dir} for beam ${beam2}" >&2
  exit 1
fi

# 2) Auto-discover corresponding native_combined uvsub MS
shopt -s nullglob
native_candidates=( "${native_dir}"/*beam"${beam2}"*.calG"${best_idx}".uvsub.ms )
if [[ ${#native_candidates[@]} -eq 0 ]]; then
  native_candidates=( "${native_dir}"/*beam"${beam2}"*.uvsub.ms )
fi
shopt -u nullglob

if [[ ${#native_candidates[@]} -ne 1 ]]; then
  echo "ERROR: Expected 1 native_combined uvsub MS for ${SBID} beam ${beam2}, found ${#native_candidates[@]}: ${native_candidates[*]}" >&2
  exit 1
fi
native_ms="${native_candidates[0]}"

echo "============================================================"
echo "Retrospective RACS-low 3 astrometric calibration"
echo "  SBID      : ${SBID}"
echo "  Beam      : ${beam2} (final selfcal index=${best_idx})"
echo "  10s MS    : ${cont_ms}"
echo "  Native MS : ${native_ms}"
echo "  Solint    : ${RETRO_RACS_SOLINT}"
echo "============================================================"

# Resolve holography cube if SKYMODEL_HOLOFILE="auto"
resolved_holo=""
if [[ "${SKYMODEL_HOLOFILE}" == "auto" ]]; then
  shopt -s nullglob
  holo_matches=( "${obs_root}/LinmosBeamImages"/akpb.*.cube.fits )
  shopt -u nullglob
  if [[ ${#holo_matches[@]} -gt 0 ]]; then
    resolved_holo="${holo_matches[0]}"
    echo "Auto-detected holography cube: ${resolved_holo}"
  else
    echo "INFO: No holography cube under ${obs_root}/LinmosBeamImages; using Gaussian PB."
  fi
elif [[ -n "${SKYMODEL_HOLOFILE}" ]]; then
  resolved_holo="${SKYMODEL_HOLOFILE}"
fi

export APPTAINER_BINDPATH="${APPTAINER_BINDPATH:-${BIND_SRC},${DATA_ROOT},${SCRIPT_DIR}}"

# 3) Build RACS-low 3 sky model and predict into cont_ms MODEL_DATA
sm_cmd=(
  python3 "${SKYMODEL_SCRIPT}"
  --ms "${cont_ms}"
  --beam "${beam}"
  --catalogue-path "${SKYMODEL_CATALOGUE_PATH}"
  --catalogue-freq "${SKYMODEL_CATALOGUE_FREQ}"
  --catalogue-ra-col "${SKYMODEL_CATALOGUE_RA_COL}"
  --catalogue-dec-col "${SKYMODEL_CATALOGUE_DEC_COL}"
  --catalogue-radec-unit "${SKYMODEL_CATALOGUE_RADEC_UNIT}"
  --catalogue-flux-col "${SKYMODEL_CATALOGUE_FLUX_COL}"
  --catalogue-flux-unit "${SKYMODEL_CATALOGUE_FLUX_UNIT}"
  --catalogue-name-col "${SKYMODEL_CATALOGUE_NAME_COL}"
  --catalogue-maj-col "${SKYMODEL_CATALOGUE_MAJ_COL}"
  --catalogue-min-col "${SKYMODEL_CATALOGUE_MIN_COL}"
  --catalogue-pa-col "${SKYMODEL_CATALOGUE_PA_COL}"
  --catalogue-shape-unit "${SKYMODEL_CATALOGUE_SHAPE_UNIT}"
  --catalogue-sizes-deconvolved "${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED}"
  --holography-taper "${SKYMODEL_HOLOGRAPHY_TAPER}"
  --rotate-pa-to-phase-centre "${SKYMODEL_ROTATE_PA}"
  --assumed-alpha "${SKYMODEL_ASSUMED_ALPHA}"
  --assumed-beta "${SKYMODEL_ASSUMED_BETA}"
  --flux-cutoff "${SKYMODEL_FLUX_CUTOFF}"
  --fwhm-scale-cutoff "${SKYMODEL_FWHM_SCALE_CUTOFF}"
  --predict-mode "${SKYMODEL_PREDICT_MODE}"
  --calibrate-sif "${FLINT_CALIBRATE_SIF}"
  --output-column MODEL_DATA
)
[[ -n "${resolved_holo}" ]] && sm_cmd+=( --holofile "${resolved_holo}" )

set +e
"${sm_cmd[@]}"
sm_rc=$?
set -e

if (( sm_rc == 42 )); then
  echo "WARN: No RACS-low 3 sources survived cuts for ${SBID} beam ${beam2}; leaving native MS unchanged."
  printf 'STATUS=NO_SOURCES\nTIMESTAMP=%s\nCONT_MS=%s\nNATIVE_MS=%s\n' "$(date -Iseconds)" "${cont_ms}" "${native_ms}" > "${marker_file}"
  exit 0
elif (( sm_rc != 0 )); then
  echo "ERROR: Sky-model build/predict failed for ${cont_ms} (rc=${sm_rc})." >&2
  exit "${sm_rc}"
fi

# 4) Solve phase-only Gracs on 10s cont_ms and apply to cont_out_ms + native_ms (in-place)
cal_dir="${cont_dir}/caltables_racs_retro"
mkdir -p "${cal_dir}"
cont_base="$(basename "${cont_ms}" .ms)"
caltable="${cal_dir}/${cont_base}_racs_low3_p.sol_${RETRO_RACS_SOLINT}.Gracs"
cont_out_ms="${cont_ms%.ms}.racs_cal.ms"

set +e
apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_CASA_SIF}" \
  python3 "${RETRO_CAL_SCRIPT}" \
    --cont-ms "${cont_ms}" \
    --caltable "${caltable}" \
    --cont-out-ms "${cont_out_ms}" \
    --native-ms "${native_ms}" \
    --solint "${RETRO_RACS_SOLINT}" \
    --combine "${RETRO_RACS_COMBINE}" \
    --minsnr "${RETRO_RACS_MINSNR}" \
    --uvrange "${RETRO_RACS_UVRANGE}" \
    --applymode "${RETRO_RACS_APPLYMODE}"
rc=$?
set -e

if (( rc == 43 )); then
  echo "WARN: Retrospective RACS-cal QC failed for ${SBID} beam ${beam2}; native MS left untouched."
  printf 'STATUS=QC_FAILED\nTIMESTAMP=%s\nCONT_MS=%s\nNATIVE_MS=%s\n' "$(date -Iseconds)" "${cont_ms}" "${native_ms}" > "${marker_file}"
  exit 0
elif (( rc != 0 )); then
  echo "ERROR: Retrospective RACS-cal failed for ${SBID} beam ${beam2} (rc=${rc})." >&2
  exit "${rc}"
fi

# 5) Optionally re-image RACS-calibrated 10s continuum image and install into continuum_images/
if [[ "${RETRO_RACS_REIMAGE_CONT}" == "1" ]]; then
  outname="${cont_out_ms%.ms}.racs_cal_img"
  echo "Re-imaging RACS-calibrated 10s continuum image -> ${outname}-MFS-image.fits"
  apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_WSCLEAN_SIF}" \
    wsclean -name "${outname}" ${RETRO_RACS_WSCLEAN_OPTS} "${cont_out_ms}" 2>&1 | tee "${outname}.wsclean.log"
  rm -rf "${outname}"*-00*-dirty.fits "${outname}-MFS-dirty.fits" \
         "${outname}"*-00*-psf.fits "${outname}-MFS-psf.fits" \
         "${outname}"*-00*-image.fits "${outname}"*-00*-residual.fits "${outname}-MFS-residual.fits"
  mkdir -p "${cont_img_dir}"
  cp -f "${outname}-MFS-image.fits" "${cont_img_dir}/"
  echo "Installed RACS-calibrated continuum image -> ${cont_img_dir}/$(basename "${outname}-MFS-image.fits")"
fi

printf 'STATUS=PASSED\nTIMESTAMP=%s\nSOLINT=%s\nCALTABLE=%s\nCONT_MS=%s\nCONT_OUT_MS=%s\nNATIVE_MS=%s\n' \
  "$(date -Iseconds)" "${RETRO_RACS_SOLINT}" "${caltable}" "${cont_ms}" "${cont_out_ms}" "${native_ms}" > "${marker_file}"

echo "Retrospective RACS-cal complete for ${SBID} beam ${beam2}."
