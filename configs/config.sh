#!/usr/bin/env bash
# =============================================================================
# ASKAP high-time-res imaging/selfcal/uvsub/transient pipeline - configuration
# =============================================================================
# Usage:
#   ./pipeline.sh SBID=SBXXXXXX CONFIG=/path/to/config.sh
#
# Notes:
# - Values set here are ALWAYS applied when this file is sourced, regardless
#   of any previously exported environment variables.  Edit this file to change
#   any setting; do not rely on exporting variables before invocation.
# - Exceptions (kept as ${VAR:-default} so they can be set externally):
#     DRY_RUN, DRY_FAKE_START, DRY_PRINT_CMDS, USER, CLEANUP_INTERMEDIATES, KEEP_CALB0
# - Keep strings double-quoted; paths without spaces are fine unquoted.
# =============================================================================

# =============================================================================
# 1. Global Context & Resources
# =============================================================================
export USER="${USER:-$(whoami)}"
# SBID="${SBID:-SB77974}"

# Auto-detect cluster unless LOTRUN_CLUSTER is explicitly set (ozstar | ozstar-aphid | virga)
if [[ -z "${LOTRUN_CLUSTER:-}" ]]; then
  if [[ -d "/fred/oz451" ]]; then
    LOTRUN_CLUSTER="ozstar"
  else
    LOTRUN_CLUSTER="virga"
  fi
fi
export LOTRUN_CLUSTER

CONT_OUT_SUBDIR="cont_combined"
CONT_CALTABLE_DIR="caltables"
NATIVE_OUT_SUBDIR="native_combined"

case "${LOTRUN_CLUSTER}" in
  ozstar)
    # -------------------------------------------------------------------------
    # System Profile 1: OzSTAR Default (/fred/oz451)
    # -------------------------------------------------------------------------
    export USER_PATH="/fred/oz451"
    export DATA_SRC_ROOT="${DATA_SRC_ROOT:-${USER_PATH}/data/craco}"
    export DATA_ROOT="${USER_PATH}/${USER}/data"
    export OUT_ROOT="${USER_PATH}/${USER}/data"
    export CONT_OUT_ROOT="${USER_PATH}/${USER}/data"
    export NATIVE_OUT_ROOT="${USER_PATH}/${USER}/data"
    export BIND_SRC="${USER_PATH}"
    export APPTAINER_BINDPATH="${USER_PATH}"
    export CONTAINER_DIR="${USER_PATH}/${USER}/containers"
    export LOG_DIR="${USER_PATH}/${USER}/lotrun_processing/logs"
    export SCRIPT_DIR="${USER_PATH}/${USER}/scripts/lotrun_processing"
    export CRYSTALBALL_ENV="${USER_PATH}/${USER}/scripts/crystalball_nt"
    export USE_CONTAINER="False"
    export DOWNLOAD_PARTITION="datamover"
    export SBATCH_ACCOUNT="oz451"
    export SLURM_ACCOUNT="oz451"
    export CUPY_CACHE_DIR="${USER_PATH}/${USER}/.cupy_cache"
    export GLOBAL_SCRATCH_DIR="/aphid/scratch-3month/${USER}/lotrun_processing"
    export LOTRUN_CUDA_MODULE="${LOTRUN_CUDA_MODULE:-cuda/12.2.0}"
    export LOTRUN_CMAKE_MODULE="${LOTRUN_CMAKE_MODULE:-cmake/3.27.6}"
    export LOTRUN_CUDA_HOME="${LOTRUN_CUDA_HOME:-/apps/modules/software/CUDA/12.2.0}"
    export LOTRUN_PYTHON_MODULE="${LOTRUN_PYTHON_MODULE:-python-scientific/3.11.5-foss-2023b}"
    export DS_PROJECT="oz451"
    export DS_SLURM_ACCOUNT="oz451"
    export DS_SLURM_PARTITION="milan"
    export CB_DASK_SLURM_ACCOUNT="oz451"
    export CB_DASK_SLURM_PARTITION="milan"
    export FD_GPU_PARTITION="milan-c,milan-gpu"
    export FD_GPU_GRES="gpu:a100:1"
    ;;
  ozstar-aphid)
    # -------------------------------------------------------------------------
    # System Profile 2: OzSTAR Fast Scratch (/aphid/scratch-3month)
    # -------------------------------------------------------------------------
    export USER_PATH="/aphid/scratch-3month/${USER}"
    export DATA_SRC_ROOT="/fred/oz451/data/craco"
    export DATA_ROOT="${USER_PATH}/data"
    export OUT_ROOT="${USER_PATH}/data"
    export CONT_OUT_ROOT="${USER_PATH}/data"
    export NATIVE_OUT_ROOT="${USER_PATH}/data"
    export BIND_SRC="/fred/oz451"
    export APPTAINER_BINDPATH="/fred/oz451,/aphid/scratch-3month"
    export CONTAINER_DIR="/fred/oz451/${USER}/containers"
    export LOG_DIR="${USER_PATH}/lotrun_processing/logs"
    export SCRIPT_DIR="/fred/oz451/${USER}/scripts/lotrun_processing"
    export CRYSTALBALL_ENV="/fred/oz451/${USER}/scripts/crystalball_nt"
    export USE_CONTAINER="False"
    export DOWNLOAD_PARTITION="datamover"
    export SBATCH_ACCOUNT="oz451"
    export SLURM_ACCOUNT="oz451"
    export CUPY_CACHE_DIR="/fred/oz451/${USER}/.cupy_cache"
    export GLOBAL_SCRATCH_DIR="${USER_PATH}/lotrun_processing"
    export LOTRUN_CUDA_MODULE="${LOTRUN_CUDA_MODULE:-cuda/12.2.0}"
    export LOTRUN_CMAKE_MODULE="${LOTRUN_CMAKE_MODULE:-cmake/3.27.6}"
    export LOTRUN_CUDA_HOME="${LOTRUN_CUDA_HOME:-/apps/modules/software/CUDA/12.2.0}"
    export LOTRUN_PYTHON_MODULE="${LOTRUN_PYTHON_MODULE:-python-scientific/3.11.5-foss-2023b}"
    export DS_PROJECT="oz451"
    export DS_SLURM_ACCOUNT="oz451"
    export DS_SLURM_PARTITION="milan"
    export CB_DASK_SLURM_ACCOUNT="oz451"
    export CB_DASK_SLURM_PARTITION="milan"
    export FD_GPU_PARTITION="milan-c,milan-gpu"
    export FD_GPU_GRES="gpu:a100:1"
    ;;
  virga|petrichor)
    # -------------------------------------------------------------------------
    # System Profile 3: Petrichor / Virga (/scratch3/<user>/lotrun)
    # Software & containers live persistently in /datasets/work/allegro-store/work/data/lotrun
    # and are symlinked into /scratch3/<user>/lotrun/{scripts,containers}.
    # -------------------------------------------------------------------------
    export USER_PATH="/scratch3/${USER}/lotrun"
    PERSISTENT_SOFTWARE_ROOT="/datasets/work/allegro-store/work/data/lotrun"
    export DATA_SRC_ROOT="${USER_PATH}/data/craco"
    export DATA_ROOT="${USER_PATH}/data"
    export OUT_ROOT="${USER_PATH}/data"
    export CONT_OUT_ROOT="${USER_PATH}/data"
    export NATIVE_OUT_ROOT="${USER_PATH}/data"
    export BIND_SRC="${USER_PATH}"
    export APPTAINER_BINDPATH="${USER_PATH},${PERSISTENT_SOFTWARE_ROOT}"
    export CONTAINER_DIR="${USER_PATH}/containers"
    export LOG_DIR="${USER_PATH}/logs/lotrun_processing"
    export SCRIPT_DIR="${USER_PATH}/scripts/lotrun_processing"
    export CRYSTALBALL_ENV="${USER_PATH}/scripts/crystalball_env"
    export CRYSTALBALL_ENV_PETRICHOR="${USER_PATH}/scripts/crystalball_env_petrichor"
    export USE_CONTAINER="False"
    export DOWNLOAD_PARTITION="io"
    export SBATCH_ACCOUNT="OD-241659"
    export SLURM_ACCOUNT="OD-241659"
    export SBATCH_PARTITION="h2,h24,defq"
    export CUPY_CACHE_DIR="${USER_PATH}/.cupy_cache"
    export GLOBAL_SCRATCH_DIR="${USER_PATH}/scratch/lotrun_processing"
    export LOTRUN_CUDA_MODULE="${LOTRUN_CUDA_MODULE:-cuda/12.4.1}"
    export LOTRUN_CMAKE_MODULE="${LOTRUN_CMAKE_MODULE:-cmake/3.31.0}"
    export LOTRUN_CUDA_HOME="${LOTRUN_CUDA_HOME:-/apps/cuda/12.4.1}"
    export LOTRUN_PYTHON_MODULE="${LOTRUN_PYTHON_MODULE:-}"
    export DS_PROJECT="OD-241659"
    export DS_SLURM_ACCOUNT="OD-241659"
    export DS_SLURM_PARTITION="h2,h24,defq"
    export CB_DASK_SLURM_ACCOUNT="OD-241659"
    export CB_DASK_SLURM_PARTITION="h2,h24,defq"
    export FD_GPU_PARTITION=""
    export FD_GPU_GRES="gpu:1"
    export FD_GPU_ARRAY_CONCURRENCY="0" # 0 = unthrottled (allow all beams to run at once)
    ;;
  *)
    echo "ERROR: Unknown LOTRUN_CLUSTER='${LOTRUN_CLUSTER}' (expected ozstar, ozstar-aphid, virga, or petrichor)" >&2
    return 1 2>/dev/null || exit 1
    ;;
esac

# -------------------- Dry-run controls --------------------
# When DRY_RUN=1, no sbatch calls are made; commands are printed and fake JIDs returned.
DRY_RUN="${DRY_RUN:-0}"
DRY_FAKE_START="${DRY_FAKE_START:-490000}"
DRY_PRINT_CMDS="${DRY_PRINT_CMDS:-1}"

# -------------------- Containers -----------------------
: "${CONTAINER_DIR:?CONTAINER_DIR must be set in active profile}"
export USE_CONTAINER="${USE_CONTAINER:-False}" # Set to "True" to run via the casacore SIF container, or "False" to run via local venv
export FLINT_WSCLEAN_SIF="${CONTAINER_DIR}/flint-containers_wsclean.sif"
export FLINT_CASA_SIF="${CONTAINER_DIR}/flint-containers_casa.sif"
export CASA_SIF="${FLINT_CASA_SIF}"
export FLINT_CALIBRATE_SIF="${CONTAINER_DIR}/flint-containers_calibrate.sif"
export FLINT_AOFLAGGER_SIF="${CONTAINER_DIR}/flint-containers_aoflagger.sif"
export CRYSTALBALL_SIF="${CONTAINER_DIR}/casacore.sif"
export EYEPATCH_SIF="${CRYSTALBALL_SIF}"

# -------------------- General Parameters ----------------
CLOBBER="True" #clobber uvfits before importing | set to "True" or 1 to enable
CLEANUP_INTERMEDIATES="${CLEANUP_INTERMEDIATES:-1}" # 1 = delete superseded per-scan MSs after downstream output is verified
KEEP_CALB0="${KEEP_CALB0:-1}" # 1 = keep *.calB0.ms for re-branching selfcal; 0 = also delete after applycal
ARRAY_SPEC="0-35"
BIGARRAY_SPEC="0-500"

# -------------------- download and symlink --------------
CASDA_USERNAME="${CASDA_USERNAME:-andrew.zic@csiro.au}"
DOWNLOAD_WORKERS="16"
FORCE_DOWNLOAD="0"
FORCE_SYMLINK="0"
NO_DOWNLOAD="0"
: "${DOWNLOAD_PARTITION:?DOWNLOAD_PARTITION must be set in active profile}"
DOWNLOAD_CPUS="16"
DOWNLOAD_MEM="3800M"
DOWNLOAD_TIME="04:00:00"
LOCAL_DOWNLOAD="0"
VIS_DL_OPTIONS=""
DL_SCRIPT="${SCRIPT_DIR}/scripts/utils/download_uvfits.sh"
RUN_DOWNLOAD="${SCRIPT_DIR}/scripts/slurm/run_download.sh"

# =============================================================================
# 2. Import
# =============================================================================
RUN_IMPORT="${SCRIPT_DIR}/scripts/slurm/run_import.sh"
IMPORT_SCRIPT="${SCRIPT_DIR}/src/casa/import_array.py"
IMPORT_CPUS="2"
IMPORT_MEM="4G"
IMPORT_TIME="00:25:00"
UVFITS_PATTERN="20??*/*beam*.uvfits"

# =============================================================================
# 3. Flagging & Quack
# =============================================================================
RUN_QUACK="${SCRIPT_DIR}/scripts/slurm/run_quack_beams.sh"
QUACK_SCRIPT="${SCRIPT_DIR}/src/casa/quack_ms_beams.py"
QUACK_MEM="2G"
QUACK_TIME="00:15:00"
FLAG_QUACK_PATTERN="20??*/*beam{beam:02d}*.20????????????.ms"

RUN_FLAG="${SCRIPT_DIR}/scripts/slurm/run_flag.sh"
FLAG_COLUMN="DATA"
FLAG_CPUS="4"
FLAG_MEM="12G"
FLAG_TIME="00:15:00"
FLAG_NATIVE_PATTERN="20??*/*beam*.20????????????.ms"
FLAG_CALB0_PATTERN="20??*/*beam*.20????????????.calB0.ms"
FLAG_AVG_PATTERN="20??*/*beam*.20????????????.avg.calB0.ms"
FLAG_SELFCAL_PATTERN="cont_combined/*beam{beam:02d}.avg.selfcal_{index}.ms"

RUN_FLAGOUTER="${SCRIPT_DIR}/scripts/slurm/run_flagouter_beams.sh"
FLAGOUTER_SCRIPT="${SCRIPT_DIR}/src/casa/flagouter_beams.py"

# =============================================================================
# 4. Bandpass / Applycal
# =============================================================================
RUN_BANDPASS="${SCRIPT_DIR}/scripts/slurm/run_applycal_beams.sh"
BANDPASS_SCRIPT="${SCRIPT_DIR}/src/casa/applycal_ms_beams.py"
BANDPASS_TIME="01:00:00"
BANDPASS_INPUT_PATTERN="20??*/*beam{beam:02d}*.20????????????.ms"
BANDPASS_CAL_DIR="CRACO-Calibration-Tables-${SBID}"

RUN_APPLYCAL="${SCRIPT_DIR}/scripts/slurm/run_applycal_beams.sh"
APPLYCAL_SCRIPT="${SCRIPT_DIR}/src/casa/applycal_ms_beams.py"
APPLYCAL_TIME="01:30:00"
APPLYCAL_NATIVE_START_PATTERN="20????????????/*beam{beam:02d}*.20????????????.calB0.ms"

# =============================================================================
# 5. Averaging
# =============================================================================
RUN_AVERAGE="${SCRIPT_DIR}/scripts/slurm/run_average_beams.sh"
AVERAGE_SCRIPT="${SCRIPT_DIR}/src/casa/average_ms_beams.py"
AVERAGE_PYTHON="apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CONTAINER_DIR}/flint-containers_casa.sif python3"
AVERAGE_CPUS="4"
AVERAGE_MEM="2G"
AVERAGE_TIME="00:15:00"
TIMEBIN="9.90s"
AVERAGE_INPUT_PATTERN="20??*/*beam*.20????????????.calB0.ms"

# =============================================================================
# 6. Concatenation
# =============================================================================
RUN_CONCAT="${SCRIPT_DIR}/scripts/slurm/run_concat_beams.sh"
CONCAT_SCRIPT="${SCRIPT_DIR}/src/casa/concat_ms_beams.py"
CONCAT_PYTHON="apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CONTAINER_DIR}/flint-containers_casa.sif python3"
CONCAT_CPUS="4"
CONCAT_MEM="8G"
CONCAT_CONT_TIME="00:30:00"
CONCAT_NATIVE_TIME="02:00:00"
CONCAT_AVG_INPUT_PATTERN="20????????????/*beam{beam:02d}*.20????????????.avg.calB0.ms"
CONCAT_NATIVE_INPUT_PATTERN="20????????????/*beam{beam:02d}*.20????????????.calG6.uvsub.ms"

# =============================================================================
# 7. Continuum Imaging & Self-Calibration
# =============================================================================
# WSClean
RUN_WSCLEAN="${SCRIPT_DIR}/scripts/slurm/run_wsclean_beams.sh"
WSCLEAN_CPUS="4"
WSCLEAN_MEM="8G"
WSCLEAN_TIME="00:30:00"
WSCLEAN_PATTERN="cont_combined/*beam{beam:02d}.avg.calB0.ms"

# WSClean options (per round)
# WSCLEAN_OPTS0..7 env vars can still be used to override individual rounds from outside.
WSCLEAN_CHANNELS_OUT=4
declare -ag WSCLEAN_OPTS
WSCLEAN_OPTS[0]="${WSCLEAN_OPTS0:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 25000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 3 -auto-mask 15.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[1]="${WSCLEAN_OPTS1:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 2 -auto-mask 15.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[2]="${WSCLEAN_OPTS2:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 8.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[3]="${WSCLEAN_OPTS3:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 5.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[4]="${WSCLEAN_OPTS4:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 3.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[5]="${WSCLEAN_OPTS5:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 5.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[6]="${WSCLEAN_OPTS6:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 4.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"
WSCLEAN_OPTS[7]="${WSCLEAN_OPTS7:-"-data-column DATA -save-source-list -multiscale -mgain 0.8 -multiscale-scale-bias 0.8 -multiscale-max-scales 5 -minuvw-m 200.0 -niter 100000 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 1.0 -auto-mask 4.0 -join-channels -channels-out ${WSCLEAN_CHANNELS_OUT} -fit-spectral-pol 3"}"


#
# Flint Masking
# RUN_FLINT_MASK="${SCRIPT_DIR}/scripts/slurm/run_flintmask_beams.sh"
# FM_CPUS="1"
# FM_MEM="1G"
# FM_TIME="00:15:00"
# FLOOD_FILL_POSITIVE_SEED_CLIP="1.1"
# FLOOD_FILL_POSITIVE_FLOOD_CLIP="0.7"
# FLOOD_FILL_MAC_BOX_SIZE="350"
# BEAM_SHAPE_ERODE_MIN_RESPONSE="0.75"


# Eye-patch Masking
RUN_EYEPATCH="${SCRIPT_DIR}/scripts/slurm/run_eyepatch_beams.sh"
RUN_FLINT_MASK="${RUN_EYEPATCH}"    # legacy alias
EP_CPUS="1"
EP_MEM="2G"
EP_TIME="00:20:00"
FM_CPUS="${EP_CPUS}"
FM_MEM="${EP_MEM}"
FM_TIME="${EP_TIME}"

# Eye-patch per-selfcal-stage masking parameters
# Index 0 corresponds to initial_scratch; indices 1..N correspond to selfcal_1..N.
# If fewer values than total stages are provided, the last value is used for remaining rounds.
declare -ag EYEPATCH_SEED_CLIP=("1.1" "1.1" "1.1" "1.1" "1.1" "1.1" "1.1" "1.1")
declare -ag EYEPATCH_FLOOD_CLIP=("0.7" "0.5" "0.1" "0.1" "0.1" "0.1" "0.1" "0.1")
declare -ag EYEPATCH_MAC_BOX_SIZE=("350" "350" "250" "250" "250" "250" "250" "250")
declare -ag EYEPATCH_BEAM_ERODE_MIN_RESPONSE=("0.75" "0.75" "0.75" "0.75" "0.75" "0.75" "0.75" "0.75")
# Leave EYEPATCH_CLEAN_SCALES commented out for automatic multi-scale discovery from WSClean logs:
# declare -ag EYEPATCH_CLEAN_SCALES=("0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128" "0,8,16,32,64,128")
declare -ag EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR=("2" "1.5" "1.5" "1.5" "1.5" "1.5" "1.5" "1.5")
declare -ag EYEPATCH_POSITIVITY=(
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
  "[false, false, true, true, true, true]"
)

# Aliases matching colleague naming conventions for convenience
seedclipOptions=("${EYEPATCH_SEED_CLIP[@]}")
floodclipOptions=("${EYEPATCH_FLOOD_CLIP[@]}")
macboxsizeOptions=("${EYEPATCH_MAC_BOX_SIZE[@]}")
beamerodeminresponseOptions=("${EYEPATCH_BEAM_ERODE_MIN_RESPONSE[@]}")
# cleanscalesOptions=("${EYEPATCH_CLEAN_SCALES[@]}")
useMacAdaptiveStepFactorOptions=("${EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR[@]}")
positivityOptions=("${EYEPATCH_POSITIVITY[@]}")

# Default single-value fallbacks (for legacy / override compatibility)
FLOOD_FILL_POSITIVE_SEED_CLIP="${EYEPATCH_SEED_CLIP[0]}"
FLOOD_FILL_POSITIVE_FLOOD_CLIP="${EYEPATCH_FLOOD_CLIP[0]}"
FLOOD_FILL_MAC_BOX_SIZE="${EYEPATCH_MAC_BOX_SIZE[0]}"
BEAM_SHAPE_ERODE_MIN_RESPONSE="${EYEPATCH_BEAM_ERODE_MIN_RESPONSE[0]}"

# Selfcal
RUN_SELFCAL="${SCRIPT_DIR}/scripts/slurm/run_selfcal_beams.sh"
SELFCAL_SCRIPT="${SCRIPT_DIR}/src/casa/selfcal_ms_beams.py"
SC_CPUS="8"
SC_MEM="4G"
SC_TIME="00:15:00"
SC_FIELD=""
SC_SPW=""
SC_REFANT=""
SC_COMBINE="scan"
SC_MINSNR="3.0"
SC_PARANG=""
SC_APPLY_CALWT="False"
SC_UVRANGE=">200m"

# Round tags & selfcal controls
declare -ag IMG_TAGS=("initial_scratch" "selfcal_1" "selfcal_2" "selfcal_3" "selfcal_4" "selfcal_5" "selfcal_6" "selfcal_7")
declare -ag SC_INDEX=(1 2 3 4 5 6 7)
declare -ag SC_CALMODE=("p" "p" "p" "p" "ap" "ap" "ap")
declare -ag SC_SOLINT=("480s" "300s" "120s" "30s" "600s" "300s" "120s")
declare -ag SC_PREFIX=("selfcal1_p" "selfcal2_p" "selfcal3_p" "selfcal4_p" "selfcal5_ap" "selfcal6_ap" "selfcal7_ap")
declare -ag SC_NSPWS=(4 4 4 4 4 4 4)

# -----------------------------------------------------------------------------
# Initial Sky-Model Self-Calibration (Round 0 - RACS-low 3 astrometric cal)
# -----------------------------------------------------------------------------
# Runs a phase-only astrometric self-calibration round (G0 -> selfcal_0.ms)
# against the RACS-low 3 component catalogue before initial_scratch imaging.
# Set ENABLE_SKYMODEL_SELFCAL="0" to disable.
ENABLE_SKYMODEL_SELFCAL="1"
RUN_SKYMODEL_SELFCAL="${SCRIPT_DIR}/scripts/slurm/run_skymodel_selfcal_beams.sh"
SKYMODEL_SCRIPT="${SCRIPT_DIR}/src/skymodel/skymodel_predict.py"
SKYMODEL_CPUS="4"
SKYMODEL_MEM="12G"
SKYMODEL_TIME="00:45:00"

# Reference catalogue settings (RACS-low3_flint_components.fits: FREQ0=943.491 MHz,
# RA/DEC in deg, Total_flux in Jy, deconvolved DC_Maj/DC_Min/DC_PA in deg)
SKYMODEL_CATALOGUE_PATH="${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits"
SKYMODEL_CATALOGUE_FREQ="943491000.0"
SKYMODEL_CATALOGUE_FREQ_COL=""
SKYMODEL_CATALOGUE_FREQ_UNIT="Hz"
SKYMODEL_CATALOGUE_RA_COL="RA"
SKYMODEL_CATALOGUE_DEC_COL="DEC"
SKYMODEL_CATALOGUE_RADEC_UNIT="deg"
SKYMODEL_CATALOGUE_FLUX_COL="Total_flux"
SKYMODEL_CATALOGUE_FLUX_UNIT="Jy"
SKYMODEL_CATALOGUE_NAME_COL="Gaussian_ID"
SKYMODEL_CATALOGUE_MAJ_COL="DC_Maj"
SKYMODEL_CATALOGUE_MIN_COL="DC_Min"
SKYMODEL_CATALOGUE_PA_COL="DC_PA"
SKYMODEL_CATALOGUE_SHAPE_UNIT="deg"
SKYMODEL_CATALOGUE_SIZES_DECONVOLVED="true"
SKYMODEL_CATALOGUE_PSF_MAJ_COL=""
SKYMODEL_CATALOGUE_PSF_MIN_COL=""
SKYMODEL_CATALOGUE_PSF_PA_COL=""
SKYMODEL_CATALOGUE_ALPHA_COL=""
SKYMODEL_CATALOGUE_BETA_COL=""

# Optional named flint catalogue fallback (used only when SKYMODEL_CATALOGUE_PATH is empty)
SKYMODEL_REF_CAT_DIR=""
SKYMODEL_REF_NAME=""

# Primary beam, selection cuts, and visibility prediction backend
# SKYMODEL_HOLOFILE="auto" discovers ${DATA_ROOT}/${SBID}/LinmosBeamImages/akpb.*.cube.fits
SKYMODEL_HOLOFILE="auto"
SKYMODEL_HOLOGRAPHY_TAPER="true"
SKYMODEL_ROTATE_PA="true"
SKYMODEL_ASSUMED_ALPHA="-0.83"
SKYMODEL_ASSUMED_BETA="0.0"
SKYMODEL_FLUX_CUTOFF="0.02"
SKYMODEL_FWHM_SCALE_CUTOFF="1.0"
SKYMODEL_WRITE_DS9_REGION="false"
SKYMODEL_PREDICT_MODE="auto"   # 'auto' (addmodel for 4-pol, dft for 1/2-pol), 'addmodel', or 'dft'

# Round 0 phase-only CASA gaincal parameters
SKYMODEL_SC_SOLINT="inf"
SKYMODEL_SC_MINSNR="0.0"
SKYMODEL_SC_UVRANGE=">200m"
SKYMODEL_SC_NSPWS="1"
SKYMODEL_SC_PREFIX="selfcal0_skymodel_p"

# -----------------------------------------------------------------------------
# Continuum scienceData Self-Calibration Transfer (optional)
# -----------------------------------------------------------------------------
# Set USE_CONTINUUM_SELFCAL="1" to adapt and apply existing continuum scienceData
# selfcal tables (G1..GN) directly to native-resolution CRACO scans instead of
# running the multi-round CRACO imaging/selfcal loop.
#
# CONTINUUM_SELFCAL_IMAGE_MODE controls continuum imaging + uvsub after native applycal:
#   - "averaged": average calibrated native scans -> concat -> init image -> Flint mask
#                 -> final deep image -> predict model into native scans -> uvsub -> concat_native
#   - "native":   concat calibrated native scans -> init image -> Flint mask -> final deep
#                 image (populates MODEL_DATA directly on native_combined MS) -> uvsub_native
#                 (no averaging or separate predict stage)
# CONTINUUM_CALTABLE_DIR="auto" discovers ASKAPsoft selfcal tables under
# CalibrationTables/<field>/calparameters.selfcal.*beamXX*.tab and falls back
# to CASA gaincal tables under continuum_visibilities/caltables.
USE_CONTINUUM_SELFCAL="1"
CONTINUUM_SELFCAL_IMAGE_MODE="averaged"
CONTINUUM_CALTABLE_DIR="auto"
CONTINUUM_ADAPTED_CALTABLE_DIR="caltables_from_continuum"
CONTINUUM_SELFCAL_INDEX="1"
CONTINUUM_SELFCAL_APPLYMODE="calflag"
CONTINUUM_SELFCAL_TIME_INTERP="linear"
CONTINUUM_SELFCAL_FREQ_INTERP="nearest"

RUN_APPLY_CONT_SELFCAL="${SCRIPT_DIR}/scripts/slurm/run_apply_continuum_selfcal_beams.sh"
APPLY_CONT_SELFCAL_SCRIPT="${SCRIPT_DIR}/src/casa/adapt_continuum_caltables.py"
APPLY_CONT_SELFCAL_CPUS="4"
APPLY_CONT_SELFCAL_MEM="8G"
APPLY_CONT_SELFCAL_TIME="01:30:00"

# Initial and final deep WSClean options when USE_CONTINUUM_SELFCAL="1"
CONTINUUM_SELFCAL_WSCLEAN_INIT_OPTS="${CONTINUUM_SELFCAL_WSCLEAN_INIT_OPTS:-"${WSCLEAN_OPTS[0]}"}"
CONTINUUM_SELFCAL_WSCLEAN_FINAL_OPTS="${CONTINUUM_SELFCAL_WSCLEAN_FINAL_OPTS:-"${WSCLEAN_OPTS[7]}"}"
# Resources for WSClean when CONTINUUM_SELFCAL_IMAGE_MODE="native"
CONT_SELFCAL_NATIVE_WSCLEAN_MEM="20G"
CONT_SELFCAL_NATIVE_WSCLEAN_TIME="02:00:00"

# Eye-patch mask wrapper and options for the continuum-selfcal imaging stage
RUN_CONT_SELFCAL_FLINTMASK="${RUN_EYEPATCH}"
CONT_SELFCAL_FM_CPUS="1"
CONT_SELFCAL_FM_MEM="2G"
CONT_SELFCAL_FM_TIME="00:15:00"
CONT_SELFCAL_SEED_CLIP="1.1"
CONT_SELFCAL_FLOOD_CLIP="0.7"
CONT_SELFCAL_MAC_BOX_SIZE="350"
CONT_SELFCAL_BEAM_ERODE_MIN_RESPONSE="0.75"

# =============================================================================
# 8. Prediction & UVSub
# =============================================================================
PREDICT_TOOL="wsclean" # 'wsclean' or 'crystalball'

if [[ "${PREDICT_TOOL}" == "wsclean" ]]; then
    RUN_CB="${SCRIPT_DIR}/scripts/slurm/run_wsclean_predict_beams.sh"
    CB_TIME="00:45:00"
    CB_CPUS="2"
    CB_MEM="4G"
else
    RUN_CB="${SCRIPT_DIR}/scripts/slurm/run_crystalball_beams.sh"
    CB_TIME="03:15:00"
    CB_CPUS="4"
    CB_MEM="32G"
fi

# Crystalball specifics
CB_SOURCE_LIST_PATTERN="*beam{beam:02d}*.avg.calB0.ms"
CB_SUBDIR=""
CB_SRCLIST_SUBDIR="cont_combined"
CB_OUTPUT_COLUMN="MODEL_DATA"
CB_NUM_WORKERS="0"
CB_ROW_CHUNKS="200000"
CB_MODEL_CHUNKS="125"
CB_MEMORY_FRACTION="0.3"
CB_DISTRIBUTED="1"
CB_NATIVE_INPUT_PATTERN="20????????????/*beam{beam:02d}*.20????????????.calB0.ms"
# note that B0 will get changed to G<whatever> in the run_crystalball_beams.sh script

# Dask cluster mode
# "local"  = spawn workers on the same node (original behaviour)
# "slurm"  = submit workers as separate SLURM jobs (queue-allocated)
CB_DASK_MODE="slurm"

# --- Local-mode settings (used when CB_DASK_MODE="local") ---
CB_DASK_LOCAL_NWORKERS="4"       # max workers on this node
CB_DASK_LOCAL_WORKER_CPUS="1"    # CPUs per worker
CB_DASK_LOCAL_WORKER_MEM="7G"    # memory per worker

# --- SLURM-mode settings (used when CB_DASK_MODE="slurm") ---
CB_DASK_SLURM_NWORKERS="24"       # max worker jobs to submit
CB_DASK_SLURM_WORKER_CPUS="1"      # CPUs per worker job
CB_DASK_SLURM_WORKER_MEM="16G"      # memory per worker job
CB_DASK_SLURM_WORKER_TIME="03:00:00" # walltime per worker job
CB_DASK_SLURM_ACCOUNT="${CB_DASK_SLURM_ACCOUNT:-OD-241659}" # SLURM account
CB_DASK_SLURM_PARTITION="${CB_DASK_SLURM_PARTITION:-}"       # SLURM partition (empty = cluster auto-route)
CB_DASK_SLURM_TMP="5GB"             # local SSD per worker for spill

# Local directory for Dask worker scratch space (spill to disk)
CB_DASK_LOCAL_DIR="${SCRIPT_DIR}/dask-worker-space"

# UVSub
RUN_UVSUB="${SCRIPT_DIR}/scripts/slurm/run_uvsub_beams.sh"
UVSUB_SCRIPT="${SCRIPT_DIR}/src/casa/uvsub_ms_beams.py"
UVSUB_TIME="01:00:00"
UVSUB_OUT_PREFIX="uvsub"
UVSUB_CONCAT_INPUT_PATTERN="cont_combined/*beam{beam:02d}.avg.calB0.ms"
UVSUB_NATIVE_INPUT_PATTERN="20????????????/*beam{beam:02d}*.20????????????.calB0.ms"

# =============================================================================
# 9. Native Resolution Continuum Imaging
# =============================================================================
WSCLEAN_NATIVE_PATTERN="native_combined/*beam{beam:02d}*.calG6.uvsub.ms"
WSCLEAN_NATIVE_MEM="20G"
WSCLEAN_NATIVE_TIME="02:00:00"
WSCLEAN_NATIVE_OPTS="${WSCLEAN_NATIVE_OPTS:-"-data-column DATA -no-update-model-required -mgain 0.8 -minuvw-m 200.0 -niter 1 -pol xx -weight briggs 0.5 -scale 12asec -size 1536 1536 -auto-threshold 90 -auto-mask 10000"}"

# =============================================================================
# 10. FastDUCC Transient search
# =============================================================================
RUN_FASTDUCC="${SCRIPT_DIR}/scripts/slurm/run_fastducc_beams.sh"
RUN_FASTDUCC_AGG="${SCRIPT_DIR}/scripts/slurm/run_fastducc_aggregate_chunks.sh"
# Optional obs-level aggregation (leave unset/comment out to skip)
RUN_FASTDUCC_OBSAGG="${SCRIPT_DIR}/scripts/slurm/run_fastducc_aggregate_obs.sh"
FD_CPUS="1"
FD_MEM="18G" #mem request for main fastducc driver
FD_TIME="24:00:00"
FD_WORKER_TIME="08:00:00"
AGG_TIME="01:30:00"
AGG_CPUS="1"
AGG_MEM="16G"
MAX_N_CANDIDATES_PER_SOURCE="100"

CHUNK_GLOB="202?*" #was 202?*
FD_CHUNK_GLOB="native_combined*" #was 202?*
KIND="boxcar"
if [[ -z "${FASTDUCC_INPUT_PATTERN:-}" ]]; then
  FASTDUCC_INPUT_PATTERN="native_combined/*beam{beam:02d}*.calB0.uvsub.ms"
fi

# options for fastducc search/no search/plot_cands/only
# set to 1 to enable the option; leave empty string to disable
FD_NO_VAR_SEARCH="${FD_NO_VAR_SEARCH:-}"
FD_NO_BOX_SEARCH="${FD_NO_BOX_SEARCH:-}"
FD_PLOT_CANDS_ONLY="${FD_PLOT_CANDS_ONLY:-}"
FD_ENABLE_VAR_CHUNK="1" # 1 to enable per-chunk variance search; 0 to disable
FD_ENABLE_VAR_SCAN="1"  # 1 to enable per-scan variance search; 0 to disable
FD_ENABLE_VAR_OBS="1"   # 1 to enable whole per-obs variance search; 0 to disable

# FastDUCC algorithm and worker settings
FD_CHUNK_SIZE="512"
FD_CORR_MODE="single"
FD_BASIS="linear"
FD_SINGLE_POL="XX"
FD_NPIX_X="384"
FD_NPIX_Y="384"
FD_PIXSIZE_ARCSEC="22.0"
FD_THRESHOLD_SIGMA="8.0"
FD_BOXCAR_WIDTHS="1 2 4 8 12 16 24 32 48 64 96 128"
FD_VAR_THRESHOLD_SIGMA="8.0"
FD_ENABLE_LOCAL_STATS="1"
FD_LOCAL_BOX_SIZE="64"
FD_PARALLEL_MODE="dask-slurm"
FD_DASK_WORKERS="0" # 0 scales to match the expected number of time chunks (1 worker per chunk)
FD_ARRAY_CONCURRENCY="6" # throttle concurrent beams in SLURM array (e.g. 6 beams * ~118 workers = ~708 total)
FD_SLURM_CORES_PER_WORKER="1"
FD_SLURM_MEM="22GB"

# FastDUCC DedispersionPlan settings
FD_DM=""
FD_DM_LIST=""
FD_DM_MIN="0.0"
FD_DM_MAX="1000.0"
FD_DM_TOL="1.25"
FD_DEDISP_MODE="${FD_DEDISP_MODE:-fullband}"
FD_NSUBBANDS="${FD_NSUBBANDS:-16}"

# FastDUCC GPU / Direct Half-Plane Rasterisation & C2R Imaging settings
# Set FD_DEVICE="cuda" to run 1 beam per GPU (serial chunks, no Dask-SLURM workers)
FD_DEVICE="${FD_DEVICE:-cuda}"                  # 'cuda' (default), 'cpu' (Dask-SLURM workers), or 'auto'
FD_ENGINE="${FD_ENGINE:-wgridder}"              # 'wgridder' or 'direct_raster' (auto-promoted when FD_DEVICE=cuda)
FD_PRODUCT_FORMAT="${FD_PRODUCT_FORMAT:-hdf5}"  # 'hdf5' (monolithic per-(method, beam, DM) container) or 'legacy'
FD_DEFER_SUMMARY_PLOTS="${FD_DEFER_SUMMARY_PLOTS:-1}"                 # 1 = defer per-chunk PDFs during search
FD_RENDER_SUMMARY_PLOTS="${FD_RENDER_SUMMARY_PLOTS:-1}"               # 1 = render exemplar + top-N PDFs in final obsagg
FD_SUMMARY_TOP_EVENTS_PER_SOURCE="${FD_SUMMARY_TOP_EVENTS_PER_SOURCE:-5}"
FD_RASTER_MODE="${FD_RASTER_MODE:-wgridder}"    # 'wgridder', 'nearest', or 'bilinear'
FD_PAD_RADIUS="${FD_PAD_RADIUS:-6}"
FD_GPU_C2R_BATCH_SIZE="${FD_GPU_C2R_BATCH_SIZE:-256}"
FD_MIN_UV_DISTANCE_M="${FD_MIN_UV_DISTANCE_M:-200.0}"
FD_RASTER_UV_THRESHOLD="${FD_RASTER_UV_THRESHOLD:-0.0}"
FD_DO_WGRIDDING="${FD_DO_WGRIDDING:-1}"         # 1 = DUCC w-gridding enabled (default); 0 = 2D gridding (no w-term)

# GPU Slurm resource settings (used when FD_DEVICE="cuda")
FD_GPU_PARTITION="${FD_GPU_PARTITION:-}"
: "${FD_GPU_GRES:?FD_GPU_GRES must be set in active profile}"
FD_GPU_CPUS="${FD_GPU_CPUS:-4}"
FD_GPU_MEM="${FD_GPU_MEM:-32G}"
FD_GPU_TIME="${FD_GPU_TIME:-04:00:00}"
FD_GPU_CHUNK_SIZE="${FD_GPU_CHUNK_SIZE:-2048}"
FD_GPU_ARRAY_CONCURRENCY="${FD_GPU_ARRAY_CONCURRENCY-12}"

# =============================================================================
# 11. Dynamic Spectrum Extraction (opt-in; chunk-level HDF5 dynspec is default)
# =============================================================================
FD_ENABLE_EXTRACT_DS="${FD_ENABLE_EXTRACT_DS:-0}" # 1 to run full-obs extract-ds + final obsagg; 0 to stop after first obsagg
DS_ENGINE="fastducc"   # 'fastducc' (beam-batched in-memory) or 'dstools' (legacy CASA)
RUN_EXTRACT_DS="${SCRIPT_DIR}/scripts/slurm/run_fastducc_extract_ds.sh"
RUN_DSTOOLS_EXTRACT_DS="${SCRIPT_DIR}/scripts/slurm/run_dstools_extract_cands.sh"
EXTRACT_SCRIPT="${SCRIPT_DIR}/src/dstools/extract_ds_orchestrator.py"
EXTRACT_TIME="01:30:00"
EXTRACT_CPUS="1"
EXTRACT_MEM="4G"

DS_PARALLEL_MODE="dask-slurm"
DS_DASK_MIN_WORKERS="1"
DS_DASK_MAX_WORKERS="48"
DS_SLURM_CORES="2"
DS_SLURM_MEM="6GB"
DS_SLURM_WALLTIME="00:30:00"
DS_SLURM_PARTITION="${DS_SLURM_PARTITION:-}"
DS_SLURM_ACCOUNT="${DS_SLURM_ACCOUNT:-OD-241659}"
DS_MAX_BATCH_CANDS="10"
DS_CHUNK_ROWS="100000"
DS_POL="I"
DS_DATACOLUMN="DATA"
DS_MIN_SNR="8.0"
DS_MIN_UV_DISTANCE_M="200.0"
DS_MS_GLOB_TEMPLATE="**/cracoData*%s*uvsub.ms"
DS_UPDATE_SUMMARY_PLOTS="${DS_UPDATE_SUMMARY_PLOTS:-false}"
DS_VERBOSE="false"
DS_OVERWRITE="false"
DS_DRY_RUN="false"
DS_CATALOGUE=""

# =============================================================================
# 12. Utilities
# =============================================================================
RUN_COPY_CONTINUUM="${SCRIPT_DIR}/scripts/slurm/run_copy_continuum.sh"
COPY_TIME="00:15:00"
COPY_CPUS="1"
COPY_MEM="2G"

RUN_CLEARCAL="${SCRIPT_DIR}/scripts/slurm/run_clearcal_beams.sh"

# -------------------- Sanity: required dirs --------------
mkdir -p "${OUT_ROOT}"
mkdir -p "${CONT_OUT_ROOT}"
mkdir -p "${NATIVE_OUT_ROOT}"
