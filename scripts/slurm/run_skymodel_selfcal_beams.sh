#!/bin/bash
#SBATCH --job-name=skymodel_selfcal
#SBATCH --output=logs/skymodel_selfcal_%A_%a.out
#SBATCH --error=logs/skymodel_selfcal_%A_%a.err
#SBATCH --time=00:45:00
#SBATCH --cpus-per-task=4
#SBATCH --mem=12G
#SBATCH --array=0-35

set -euo pipefail

# ---------------------- User-configurable via --export ----------------------
SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
PATTERN=${PATTERN:-"cont_combined/*beam{beam:02d}.avg.calB0.ms"}
: "${BIND_SRC:?BIND_SRC must be set via config.sh}"
: "${SCRIPT_DIR:?SCRIPT_DIR must be set via config.sh}"
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
FLINT_CASA_SIF="${FLINT_CASA_SIF:-${CASA_SIF:?FLINT_CASA_SIF must be set via config.sh}}"
: "${FLINT_CALIBRATE_SIF:?FLINT_CALIBRATE_SIF must be set via config.sh}"
SKYMODEL_SCRIPT=${SKYMODEL_SCRIPT:-${SCRIPT_DIR}/src/skymodel/skymodel_predict.py}
SELFCAL_SCRIPT=${SELFCAL_SCRIPT:-${SCRIPT_DIR}/src/casa/selfcal_ms_beams.py}

# Sky-model catalogue options (defaults match RACS-low3_flint_components.fits)
SKYMODEL_CATALOGUE_PATH=${SKYMODEL_CATALOGUE_PATH:-"${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits"}
SKYMODEL_CATALOGUE_FREQ=${SKYMODEL_CATALOGUE_FREQ:-"943491000.0"}
SKYMODEL_CATALOGUE_FREQ_COL=${SKYMODEL_CATALOGUE_FREQ_COL:-""}
SKYMODEL_CATALOGUE_FREQ_UNIT=${SKYMODEL_CATALOGUE_FREQ_UNIT:-"Hz"}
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
SKYMODEL_CATALOGUE_PSF_MAJ_COL=${SKYMODEL_CATALOGUE_PSF_MAJ_COL:-""}
SKYMODEL_CATALOGUE_PSF_MIN_COL=${SKYMODEL_CATALOGUE_PSF_MIN_COL:-""}
SKYMODEL_CATALOGUE_PSF_PA_COL=${SKYMODEL_CATALOGUE_PSF_PA_COL:-""}
SKYMODEL_CATALOGUE_ALPHA_COL=${SKYMODEL_CATALOGUE_ALPHA_COL:-""}
SKYMODEL_CATALOGUE_BETA_COL=${SKYMODEL_CATALOGUE_BETA_COL:-""}

# Named flint catalogue fallback (used only when SKYMODEL_CATALOGUE_PATH is empty)
SKYMODEL_REF_CAT_DIR=${SKYMODEL_REF_CAT_DIR:-""}
SKYMODEL_REF_NAME=${SKYMODEL_REF_NAME:-""}

# Primary beam, flux/radial cuts, and prediction backend
SKYMODEL_HOLOFILE=${SKYMODEL_HOLOFILE:-"auto"}
SKYMODEL_HOLOGRAPHY_TAPER=${SKYMODEL_HOLOGRAPHY_TAPER:-"true"}
SKYMODEL_ROTATE_PA=${SKYMODEL_ROTATE_PA:-"true"}
SKYMODEL_ASSUMED_ALPHA=${SKYMODEL_ASSUMED_ALPHA:-"-0.83"}
SKYMODEL_ASSUMED_BETA=${SKYMODEL_ASSUMED_BETA:-"0.0"}
SKYMODEL_FLUX_CUTOFF=${SKYMODEL_FLUX_CUTOFF:-"0.02"}
SKYMODEL_FWHM_SCALE_CUTOFF=${SKYMODEL_FWHM_SCALE_CUTOFF:-"1.0"}
SKYMODEL_WRITE_DS9_REGION=${SKYMODEL_WRITE_DS9_REGION:-"false"}
SKYMODEL_PREDICT_MODE=${SKYMODEL_PREDICT_MODE:-"auto"}

# Round 0 CASA phase-only self-calibration parameters
SKYMODEL_SC_SOLINT=${SKYMODEL_SC_SOLINT:-"60s"}
SKYMODEL_SC_FIELD=${SKYMODEL_SC_FIELD:-""}
SKYMODEL_SC_SPW=${SKYMODEL_SC_SPW:-""}
SKYMODEL_SC_REFANT=${SKYMODEL_SC_REFANT:-""}
SKYMODEL_SC_COMBINE=${SKYMODEL_SC_COMBINE:-"scan"}
SKYMODEL_SC_MINSNR=${SKYMODEL_SC_MINSNR:-"0.0"}
SKYMODEL_SC_PARANG=${SKYMODEL_SC_PARANG:-""}
SKYMODEL_SC_PREFIX=${SKYMODEL_SC_PREFIX:-"selfcal0_skymodel_p"}
SKYMODEL_SC_PLOT_DIR=${SKYMODEL_SC_PLOT_DIR:-"plots"}
SKYMODEL_SC_APPLY_CALWT=${SKYMODEL_SC_APPLY_CALWT:-"False"}
SKYMODEL_SC_NSPWS=${SKYMODEL_SC_NSPWS:-"1"}
SKYMODEL_SC_UVRANGE=${SKYMODEL_SC_UVRANGE:-">200m"}
# ---------------------------------------------------------------------------

export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-4}"
export NUMBA_NUM_THREADS="${SLURM_CPUS_PER_TASK:-4}"

if [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true; fi
module load apptainer

unset PYTHONPATH
if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
  CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
fi
source "${CRYSTALBALL_ENV}/bin/activate"

mkdir -p logs "${SKYMODEL_SC_PLOT_DIR}"

beam="${SLURM_ARRAY_TASK_ID:-0}"
printf -v beam2 "%02d" "${beam}"
root="${DATA_ROOT}/${SBID}"
glob="${PATTERN//\{beam:02d\}/$beam2}"
search_glob="${root}/${glob}"

shopt -s nullglob
msnames=( ${search_glob} )
shopt -u nullglob

if [[ ${#msnames[@]} -eq 0 ]]; then
  echo "WARN: No MS found for SBID=${SBID} beam=${beam2} using '${search_glob}'"
  exit 0
fi

# Resolve holography cube if SKYMODEL_HOLOFILE="auto"
resolved_holo=""
if [[ "${SKYMODEL_HOLOFILE}" == "auto" ]]; then
  shopt -s nullglob
  holo_matches=( "${root}/LinmosBeamImages"/akpb.*.cube.fits )
  shopt -u nullglob
  if [[ ${#holo_matches[@]} -gt 0 ]]; then
    resolved_holo="${holo_matches[0]}"
    echo "Auto-detected holography cube: ${resolved_holo}"
  else
    echo "INFO: No holography cube found under ${root}/LinmosBeamImages; using Gaussian PB."
  fi
elif [[ -n "${SKYMODEL_HOLOFILE}" ]]; then
  resolved_holo="${SKYMODEL_HOLOFILE}"
fi

# Ensure Apptainer binds BIND_SRC, DATA_ROOT, and SCRIPT_DIR (important when running from scratch)
export APPTAINER_BINDPATH="${APPTAINER_BINDPATH:-${BIND_SRC},${DATA_ROOT},${SCRIPT_DIR}}"

for ms in "${msnames[@]}"; do
  echo "============================================================"
  echo "Round 0 sky-model self-calibration: beam=${beam2} ms=${ms}"
  echo "============================================================"

  # 1) Build sky model with flint_skymodel and predict into MODEL_DATA
  sm_cmd=(
    python3 "${SKYMODEL_SCRIPT}"
    --ms "${ms}"
    --beam "${beam}"
    --holography-taper "${SKYMODEL_HOLOGRAPHY_TAPER}"
    --rotate-pa-to-phase-centre "${SKYMODEL_ROTATE_PA}"
    --assumed-alpha "${SKYMODEL_ASSUMED_ALPHA}"
    --assumed-beta "${SKYMODEL_ASSUMED_BETA}"
    --flux-cutoff "${SKYMODEL_FLUX_CUTOFF}"
    --fwhm-scale-cutoff "${SKYMODEL_FWHM_SCALE_CUTOFF}"
    --write-ds9-region "${SKYMODEL_WRITE_DS9_REGION}"
    --predict-mode "${SKYMODEL_PREDICT_MODE}"
    --calibrate-sif "${FLINT_CALIBRATE_SIF}"
    --output-column MODEL_DATA
  )

  if [[ -n "${resolved_holo}" ]]; then
    sm_cmd+=( --holofile "${resolved_holo}" )
  fi

  if [[ -n "${SKYMODEL_CATALOGUE_PATH}" ]]; then
    sm_cmd+=(
      --catalogue-path "${SKYMODEL_CATALOGUE_PATH}"
      --catalogue-ra-col "${SKYMODEL_CATALOGUE_RA_COL}"
      --catalogue-dec-col "${SKYMODEL_CATALOGUE_DEC_COL}"
      --catalogue-radec-unit "${SKYMODEL_CATALOGUE_RADEC_UNIT}"
      --catalogue-flux-col "${SKYMODEL_CATALOGUE_FLUX_COL}"
      --catalogue-flux-unit "${SKYMODEL_CATALOGUE_FLUX_UNIT}"
    )
    [[ -n "${SKYMODEL_CATALOGUE_FREQ}" ]] && sm_cmd+=( --catalogue-freq "${SKYMODEL_CATALOGUE_FREQ}" )
    [[ -n "${SKYMODEL_CATALOGUE_FREQ_COL}" ]] && sm_cmd+=( --catalogue-freq-col "${SKYMODEL_CATALOGUE_FREQ_COL}" --catalogue-freq-unit "${SKYMODEL_CATALOGUE_FREQ_UNIT}" )
    [[ -n "${SKYMODEL_CATALOGUE_NAME_COL}" ]] && sm_cmd+=( --catalogue-name-col "${SKYMODEL_CATALOGUE_NAME_COL}" )
    if [[ -n "${SKYMODEL_CATALOGUE_MAJ_COL}" ]]; then
      sm_cmd+=(
        --catalogue-maj-col "${SKYMODEL_CATALOGUE_MAJ_COL}"
        --catalogue-min-col "${SKYMODEL_CATALOGUE_MIN_COL}"
        --catalogue-pa-col "${SKYMODEL_CATALOGUE_PA_COL}"
        --catalogue-shape-unit "${SKYMODEL_CATALOGUE_SHAPE_UNIT}"
        --catalogue-sizes-deconvolved "${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED}"
      )
      [[ -n "${SKYMODEL_CATALOGUE_PSF_MAJ_COL}" ]] && sm_cmd+=( --catalogue-psf-maj-col "${SKYMODEL_CATALOGUE_PSF_MAJ_COL}" )
      [[ -n "${SKYMODEL_CATALOGUE_PSF_MIN_COL}" ]] && sm_cmd+=( --catalogue-psf-min-col "${SKYMODEL_CATALOGUE_PSF_MIN_COL}" )
      [[ -n "${SKYMODEL_CATALOGUE_PSF_PA_COL}" ]] && sm_cmd+=( --catalogue-psf-pa-col "${SKYMODEL_CATALOGUE_PSF_PA_COL}" )
    fi
    [[ -n "${SKYMODEL_CATALOGUE_ALPHA_COL}" ]] && sm_cmd+=( --catalogue-alpha-col "${SKYMODEL_CATALOGUE_ALPHA_COL}" )
    [[ -n "${SKYMODEL_CATALOGUE_BETA_COL}" ]] && sm_cmd+=( --catalogue-beta-col "${SKYMODEL_CATALOGUE_BETA_COL}" )
  else
    [[ -n "${SKYMODEL_REF_CAT_DIR}" ]] && sm_cmd+=( --reference-catalogue-directory "${SKYMODEL_REF_CAT_DIR}" )
    [[ -n "${SKYMODEL_REF_NAME}" ]] && sm_cmd+=( --reference-name "${SKYMODEL_REF_NAME}" )
  fi

  set +e
  "${sm_cmd[@]}"
  sm_rc=$?
  set -e

  if (( sm_rc == 42 )); then
    # No sources survived cuts; copy input MS forward as selfcal_0.ms without G0
    if [[ "${ms}" =~ ^(.*)\.cal(B0|G[0-9]+)\.ms$ ]]; then
      fallback_ms="${BASH_REMATCH[1]}.selfcal_0.ms"
    elif [[ "${ms}" == *"_averaged_cal.leakage.ms" ]]; then
      fallback_ms="${ms/_averaged_cal.leakage.ms/.selfcal_0.ms}"
    else
      echo "ERROR: Cannot derive selfcal_0 MS path from '${ms}'" >&2
      exit 1
    fi
    echo "WARN: Empty sky model for beam ${beam2}; copying ${ms} -> ${fallback_ms} (no G0 table written)."
    rm -rf "${fallback_ms}" "${fallback_ms}.flagversions"
    cp -r "${ms}" "${fallback_ms}"
    continue
  elif (( sm_rc != 0 )); then
    echo "ERROR: Sky-model build/predict failed for ${ms} with exit code ${sm_rc}." >&2
    exit "${sm_rc}"
  fi

  # 2) Solve and apply phase-only Round 0 gains (G0 -> selfcal_0.ms) via CASA
  echo "Solving & applying Round 0 phase-only gains (G0) on: ${ms}"
  apptainer exec --bind "${BIND_SRC}:${BIND_SRC}" "${FLINT_CASA_SIF}" \
    python3 "${SELFCAL_SCRIPT}" \
      --ms "${ms}" \
      --index 0 \
      --solint "${SKYMODEL_SC_SOLINT}" \
      --calmode p \
      --field "${SKYMODEL_SC_FIELD}" \
      --spw "${SKYMODEL_SC_SPW}" \
      --refant "${SKYMODEL_SC_REFANT}" \
      --combine "${SKYMODEL_SC_COMBINE}" \
      --minsnr "${SKYMODEL_SC_MINSNR}" \
      --caltable-prefix "${SKYMODEL_SC_PREFIX}" \
      --plot-dir "${SKYMODEL_SC_PLOT_DIR}" \
      $( [[ -n "${SKYMODEL_SC_PARANG}" ]] && echo "--parang" ) \
      --apply-calwt "${SKYMODEL_SC_APPLY_CALWT}" \
      --nspws "${SKYMODEL_SC_NSPWS}" \
      --uvrange "${SKYMODEL_SC_UVRANGE}"
done
