#!/bin/bash
set -euo pipefail
# =============================================================================
# ASKAP high-time-res imaging/selfcal/uvsub/transient pipeline
# =============================================================================

# -------------------- Config loader --------------------
# Usage: ./pipeline.sh SBID=SBXXXXXX CONFIG=/path/to/config.sh [VERBOSE=1]
#   All arguments are optional; environment variables and defaults are used as fallback.
#   Priority: CLI arg > environment variable > default value
#   VERBOSE=1  - after each stage, echo the submitted command name and Slurm job ID to stderr

SHOW_HELP=0
CONFIG_CLI=""
SBID_CLI=""
# Parse KEY=VALUE command-line arguments
for arg in "$@"; do
  case "${arg}" in
    -h|--help|help) SHOW_HELP=1 ;;
    SBID=*)    SBID="${arg#SBID=}"; SBID_CLI="${SBID}" ;;
    CONFIG=*)  CONFIG="${arg#CONFIG=}"; CONFIG_CLI="${CONFIG}" ;;
    START_STAGE=*) START_STAGE="${arg#START_STAGE=}" ;;
    END_STAGE=*) END_STAGE="${arg#END_STAGE=}" ;;
    BEAMS=*) BEAMS="${arg#BEAMS=}" ;;
    VERBOSE=*) VERBOSE="${arg#VERBOSE=}" ;;
    NO_SYMLINK=*) NO_SYMLINK="${arg#NO_SYMLINK=}" ;;
    DRY_RUN=*) DRY_RUN="${arg#DRY_RUN=}" ;;
    USE_CONTINUUM_SELFCAL=*) USE_CONTINUUM_SELFCAL_CLI="${arg#USE_CONTINUUM_SELFCAL=}" ;;
    CONTINUUM_SELFCAL_IMAGE_MODE=*) CONTINUUM_SELFCAL_IMAGE_MODE_CLI="${arg#CONTINUUM_SELFCAL_IMAGE_MODE=}" ;;
    ENABLE_SKYMODEL_SELFCAL=*) ENABLE_SKYMODEL_SELFCAL_CLI="${arg#ENABLE_SKYMODEL_SELFCAL=}" ;;
    CLEANUP_INTERMEDIATES=*) CLEANUP_INTERMEDIATES_CLI="${arg#CLEANUP_INTERMEDIATES=}" ;;
    KEEP_CALB0=*) KEEP_CALB0_CLI="${arg#KEEP_CALB0=}" ;;
    FD_PLOT_CANDS_ONLY=*|PLOT_CANDS_ONLY=*) FD_PLOT_CANDS_ONLY_CLI="${arg#*=}" ;;
    FD_NO_VAR_SEARCH=*|NO_VAR_SEARCH=*) FD_NO_VAR_SEARCH_CLI="${arg#*=}" ;;
    FD_NO_BOX_SEARCH=*|NO_BOX_SEARCH=*) FD_NO_BOX_SEARCH_CLI="${arg#*=}" ;;
    *.sh) CONFIG="${arg}"; CONFIG_CLI="${CONFIG}" ;;
    *) echo "Unknown argument: ${arg}" >&2; exit 1 ;;
  esac
done
VERBOSE="${VERBOSE:-0}"
START_STAGE="${START_STAGE:-}"
END_STAGE="${END_STAGE:-}"
BEAMS="${BEAMS:-}"

CONFIG="${CONFIG:-config.sh}"
# Default SBID: if not provided on CLI, infer from config filename if available
if [[ -z "${SBID_CLI:-}" ]]; then
  if [[ "${CONFIG}" =~ (SB[0-9]{5,}) ]]; then
    SBID="${BASH_REMATCH[1]}"
  else
    DEFAULT_SBID="${DEFAULT_SBID:-SB77974}"
    SBID="${SBID:-${DEFAULT_SBID}}"
  fi
fi


# ----------- Required variables must be set in CONFIG (no OzSTAR fallbacks) -----------
USER="${USER:-$(whoami)}"

CONFIG_LOADED=0
if [[ -f "${CONFIG}" ]]; then
  if [[ "${SHOW_HELP}" == "0" || -n "${CONFIG_CLI}" || "${CONFIG}" != "config.sh" ]]; then
    CONFIG_LOADED=1
  fi
fi

if [[ "${CONFIG_LOADED}" == "1" ]]; then
    # shellcheck source=/dev/null
    if [[ "${SHOW_HELP}" == "0" ]]; then
      echo "sourcing config $CONFIG"
    fi
    source "${CONFIG}"
    if [[ "${SHOW_HELP}" == "0" ]]; then
      echo "sourced config"
    fi
    
    if [[ -n "${SBID_CLI:-}" ]]; then
      SBID="${SBID_CLI}"
    fi

    if [[ -n "${FD_PLOT_CANDS_ONLY_CLI+x}" ]]; then
      FD_PLOT_CANDS_ONLY="${FD_PLOT_CANDS_ONLY_CLI}"
    fi
    if [[ -n "${FD_NO_VAR_SEARCH_CLI+x}" ]]; then
      FD_NO_VAR_SEARCH="${FD_NO_VAR_SEARCH_CLI}"
    fi
    if [[ -n "${FD_NO_BOX_SEARCH_CLI+x}" ]]; then
      FD_NO_BOX_SEARCH="${FD_NO_BOX_SEARCH_CLI}"
    fi

    if [[ -n "${BEAMS:-}" ]]; then
      ARRAY_SPEC="${BEAMS}"
    fi
    if [[ -n "${USE_CONTINUUM_SELFCAL_CLI+x}" ]]; then
      USE_CONTINUUM_SELFCAL="${USE_CONTINUUM_SELFCAL_CLI}"
    fi
    if [[ -n "${CONTINUUM_SELFCAL_IMAGE_MODE_CLI+x}" ]]; then
      CONTINUUM_SELFCAL_IMAGE_MODE="${CONTINUUM_SELFCAL_IMAGE_MODE_CLI}"
    fi
    if [[ -n "${ENABLE_SKYMODEL_SELFCAL_CLI+x}" ]]; then
      ENABLE_SKYMODEL_SELFCAL="${ENABLE_SKYMODEL_SELFCAL_CLI}"
    fi
    if [[ -n "${CLEANUP_INTERMEDIATES_CLI+x}" ]]; then
      CLEANUP_INTERMEDIATES="${CLEANUP_INTERMEDIATES_CLI}"
    fi
    if [[ -n "${KEEP_CALB0_CLI+x}" ]]; then
      KEEP_CALB0="${KEEP_CALB0_CLI}"
    fi
else
  if [[ "${SHOW_HELP}" == "1" ]]; then
    SC_INDEX=(1 2 3 4 5 6 7)
    IMG_TAGS=("initial_scratch" "selfcal_1" "selfcal_2" "selfcal_3" "selfcal_4" "selfcal_5" "selfcal_6" "selfcal_7")
    SC_CALMODE=("p" "p" "p" "p" "ap" "ap" "ap")
    RUN_FASTDUCC_OBSAGG="1"
  else
    echo "Config file not found: ${CONFIG}" >&2
    echo "Create one (e.g., configs/config.sh) or pass CONFIG=/path/to/file" >&2
    exit 1
  fi
fi

# =============================================================================
# Data Preparation: symlink from DATA_SRC_ROOT, falling back to CASDA download
# =============================================================================
if [[ "${SHOW_HELP}" == "0" ]]; then
  : "${DATA_ROOT:?DATA_ROOT must be set in CONFIG}"
  : "${OUT_ROOT:?OUT_ROOT must be set in CONFIG}"
  : "${BIND_SRC:?BIND_SRC must be set in CONFIG}"
  : "${CONTAINER_DIR:?CONTAINER_DIR must be set in CONFIG}"
  : "${LOG_DIR:?LOG_DIR must be set in CONFIG}"
  : "${SCRIPT_DIR:?SCRIPT_DIR must be set in CONFIG}"
  : "${DATA_SRC_ROOT:?DATA_SRC_ROOT must be set in CONFIG}"
  : "${DOWNLOAD_PARTITION:?DOWNLOAD_PARTITION must be set in CONFIG}"
fi
DL_SCRIPT="${DL_SCRIPT:-${SCRIPT_DIR}/scripts/utils/download_uvfits.sh}"
RUN_DOWNLOAD="${RUN_DOWNLOAD:-${SCRIPT_DIR}/scripts/slurm/run_download.sh}"
SYMLINK_SCRIPT="${SYMLINK_SCRIPT:-${SCRIPT_DIR}/scripts/utils/symlink_uvfits.sh}"
CASDA_USERNAME="${CASDA_USERNAME:-andrew.zic@csiro.au}"
DOWNLOAD_WORKERS="${DOWNLOAD_WORKERS:-12}"
DOWNLOAD_CPUS="${DOWNLOAD_CPUS:-16}"
DOWNLOAD_MEM="${DOWNLOAD_MEM:-3800M}"
DOWNLOAD_TIME="${DOWNLOAD_TIME:-05:00:00}"
LOCAL_DOWNLOAD="${LOCAL_DOWNLOAD:-0}"
FORCE_DOWNLOAD="${FORCE_DOWNLOAD:-0}"
FORCE_SYMLINK="${FORCE_SYMLINK:-0}"
NO_DOWNLOAD="${NO_DOWNLOAD:-0}"


USE_CONTINUUM_SELFCAL="${USE_CONTINUUM_SELFCAL:-0}"
if [[ -n "${USE_CONTINUUM_SELFCAL_CLI+x}" ]]; then
  USE_CONTINUUM_SELFCAL="${USE_CONTINUUM_SELFCAL_CLI}"
fi
ENABLE_SKYMODEL_SELFCAL="${ENABLE_SKYMODEL_SELFCAL:-1}"
if [[ -n "${ENABLE_SKYMODEL_SELFCAL_CLI+x}" ]]; then
  ENABLE_SKYMODEL_SELFCAL="${ENABLE_SKYMODEL_SELFCAL_CLI}"
fi
CONTINUUM_SELFCAL_IMAGE_MODE="${CONTINUUM_SELFCAL_IMAGE_MODE:-averaged}"
if [[ -n "${CONTINUUM_SELFCAL_IMAGE_MODE_CLI+x}" ]]; then
  CONTINUUM_SELFCAL_IMAGE_MODE="${CONTINUUM_SELFCAL_IMAGE_MODE_CLI}"
fi
if [[ "${USE_CONTINUUM_SELFCAL}" == "1" && "${CONTINUUM_SELFCAL_IMAGE_MODE}" != "averaged" && "${CONTINUUM_SELFCAL_IMAGE_MODE}" != "native" ]]; then
  echo "Error: CONTINUUM_SELFCAL_IMAGE_MODE must be 'averaged' or 'native' (got '${CONTINUUM_SELFCAL_IMAGE_MODE}')" >&2
  exit 1
fi

CLEANUP_INTERMEDIATES="${CLEANUP_INTERMEDIATES:-1}"
if [[ -n "${CLEANUP_INTERMEDIATES_CLI+x}" ]]; then
  CLEANUP_INTERMEDIATES="${CLEANUP_INTERMEDIATES_CLI}"
fi
KEEP_CALB0="${KEEP_CALB0:-1}"
if [[ -n "${KEEP_CALB0_CLI+x}" ]]; then
  KEEP_CALB0="${KEEP_CALB0_CLI}"
fi
if [[ "${CLEANUP_INTERMEDIATES}" != "0" && "${CLEANUP_INTERMEDIATES}" != "1" ]]; then
  echo "Error: CLEANUP_INTERMEDIATES must be '0' or '1' (got '${CLEANUP_INTERMEDIATES}')" >&2
  exit 1
fi
if [[ "${KEEP_CALB0}" != "0" && "${KEEP_CALB0}" != "1" ]]; then
  echo "Error: KEEP_CALB0 must be '0' or '1' (got '${KEEP_CALB0}')" >&2
  exit 1
fi

delete_prev_intermediates=""
delete_prev_calb0=""
if [[ "${CLEANUP_INTERMEDIATES}" == "1" ]]; then
  delete_prev_intermediates="--delete-previous"
  if [[ "${KEEP_CALB0}" == "0" ]]; then
    delete_prev_calb0="--delete-previous"
  fi
fi

__DRY_JID_SEQ="${DRY_FAKE_START:-490000}"

if [[ "${USE_CONTINUUM_SELFCAL}" == "1" ]]; then
  cont_calg_idx="${CONTINUUM_SELFCAL_INDEX:-1}"
  if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
    if [[ "${CONTINUUM_SELFCAL_IMAGE_MODE}" == "native" ]]; then
      last_idx="0"
      final_img_tag="selfcal_0"
    else
      last_idx="$(( cont_calg_idx + 1 ))"
      final_img_tag="selfcal_${last_idx}"
    fi
  else
    last_idx="${cont_calg_idx}"
    final_img_tag="selfcal_${last_idx}"
  fi
  active_caltable_dir="${CONTINUUM_ADAPTED_CALTABLE_DIR:-caltables_from_continuum}"
else
  last_idx="${SC_INDEX[$((${#SC_INDEX[@]}-1))]}"
  final_img_tag="${IMG_TAGS[${last_idx}]}"
  active_caltable_dir="${CONT_CALTABLE_DIR:-caltables}"
fi

if [[ "${USE_CONTINUUM_SELFCAL}" == "1" && "${ENABLE_SKYMODEL_SELFCAL}" == "1" && "${CONTINUUM_SELFCAL_IMAGE_MODE}" == "native" ]]; then
  WSCLEAN_NATIVE_PATTERN="${NATIVE_OUT_SUBDIR}/*beam{beam:02d}*.selfcal_0.uvsub.ms"
  FASTDUCC_INPUT_PATTERN="${NATIVE_OUT_SUBDIR}/*beam{beam:02d}*.selfcal_0.uvsub.ms"
else
  if [[ -n "${CONCAT_NATIVE_INPUT_PATTERN:-}" ]]; then
    CONCAT_NATIVE_INPUT_PATTERN="${CONCAT_NATIVE_INPUT_PATTERN/G6/G${last_idx}}"
  fi
  if [[ -n "${WSCLEAN_NATIVE_PATTERN:-}" ]]; then
    WSCLEAN_NATIVE_PATTERN="${WSCLEAN_NATIVE_PATTERN/G6/G${last_idx}}"
  fi
fi


# Sync eyepatch aliases if defined
[[ -n "${seedclipOptions+x}" && ${#seedclipOptions[@]} -gt 0 ]] && EYEPATCH_SEED_CLIP=("${seedclipOptions[@]}")
[[ -n "${floodclipOptions+x}" && ${#floodclipOptions[@]} -gt 0 ]] && EYEPATCH_FLOOD_CLIP=("${floodclipOptions[@]}")
[[ -n "${macboxsizeOptions+x}" && ${#macboxsizeOptions[@]} -gt 0 ]] && EYEPATCH_MAC_BOX_SIZE=("${macboxsizeOptions[@]}")
[[ -n "${beamerodeminresponseOptions+x}" && ${#beamerodeminresponseOptions[@]} -gt 0 ]] && EYEPATCH_BEAM_ERODE_MIN_RESPONSE=("${beamerodeminresponseOptions[@]}")
[[ -n "${cleanscalesOptions+x}" && ${#cleanscalesOptions[@]} -gt 0 ]] && EYEPATCH_CLEAN_SCALES=("${cleanscalesOptions[@]}")
[[ -n "${useMacAdaptiveStepFactorOptions+x}" && ${#useMacAdaptiveStepFactorOptions[@]} -gt 0 ]] && EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR=("${useMacAdaptiveStepFactorOptions[@]}")

RUN_EYEPATCH="${RUN_EYEPATCH:-${RUN_FLINT_MASK:-${SCRIPT_DIR}/scripts/slurm/run_eyepatch_beams.sh}}"
EP_TIME="${EP_TIME:-${FM_TIME:-00:20:00}}"
EP_CPUS="${EP_CPUS:-${FM_CPUS:-1}}"
EP_MEM="${EP_MEM:-${FM_MEM:-2G}}"
AGG_TIME="${AGG_TIME:-00:30:00}"
AGG_CPUS="${AGG_CPUS:-1}"
AGG_MEM="${AGG_MEM:-8G}"
MAX_N_CANDIDATES_PER_SOURCE="${MAX_N_CANDIDATES_PER_SOURCE:-100}"

# -------------------- STAGE SKIP LIST --------------------
declare -ag PIPELINE_STAGES=(
  "download"
  "importuvfits"
  "quack_native"
  "flag_native"
  "bandpass_B0"
  "flag_calB0"
)
if [[ "${USE_CONTINUUM_SELFCAL}" == "1" ]]; then
  if [[ "${CONTINUUM_SELFCAL_IMAGE_MODE}" == "native" ]]; then
    PIPELINE_STAGES+=(
      "applycal_cont_selfcal_native"
      "concat_native"
    )
    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      PIPELINE_STAGES+=( "skymodel_selfcal_0" )
    fi
    PIPELINE_STAGES+=(
      "wsclean_cont_selfcal_init"
      "flintmask_cont_selfcal"
      "wsclean_cont_selfcal_final"
      "copy_continuum"
      "uvsub_native"
    )
  else
    PIPELINE_STAGES+=(
      "applycal_cont_selfcal_native"
      "average"
      "flag_avg"
      "concat"
    )
    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      PIPELINE_STAGES+=( "skymodel_selfcal_0" )
    fi
    PIPELINE_STAGES+=(
      "wsclean_cont_selfcal_init"
      "flintmask_cont_selfcal"
      "wsclean_cont_selfcal_final"
      "copy_continuum"
      "uvsub_concat"
    )
    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      PIPELINE_STAGES+=( "applycal_skymodel_native" )
    fi
    PIPELINE_STAGES+=(
      "predict_native"
      "uvsub_native"
      "concat_native"
    )
  fi
else
  PIPELINE_STAGES+=(
    "average"
    "flag_avg"
    "concat"
  )
  if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
    PIPELINE_STAGES+=( "skymodel_selfcal_0" )
  fi
  PIPELINE_STAGES+=(
    "wsclean_initial_scratch"
    "eyepatch_initial_scratch"
  )
  for r in "${!SC_INDEX[@]}"; do
    img_tag="${IMG_TAGS[$((r+1))]}"
    PIPELINE_STAGES+=( "wsclean_${img_tag}" "eyepatch_${img_tag}" "selfcal_${img_tag}" )

    do_flag=0
    if [[ "${SC_CALMODE[$r]:-}" == "ap" ]]; then
      do_flag=1
    elif [[ "${SC_CALMODE[$((r+1))]:-}" == "ap" ]]; then
      do_flag=1
    fi
    if (( do_flag == 1 )); then
      PIPELINE_STAGES+=( "flag_selfcal_${img_tag}" )
    fi
  done
  PIPELINE_STAGES+=(
    "wsclean_${IMG_TAGS[${last_idx}]}_final"
    "copy_continuum"
    "eyepatch_${IMG_TAGS[${last_idx}]}_final"
    "uvsub_concat"
    "applycal_native"
    "predict_native"
    "uvsub_native"
    "concat_native"
  )
fi
PIPELINE_STAGES+=(
  "wsclean_native"
  "fastducc"
  "fastducc_aggregate_chunks"
)
if [[ -n "${RUN_FASTDUCC_OBSAGG:-}" ]]; then
  PIPELINE_STAGES+=( "fastducc_obsagg" )
fi
for kind in "boxcar"; do
  PIPELINE_STAGES+=( "fastducc_extract_ds_${kind}" )
done
if [[ -n "${RUN_FASTDUCC_OBSAGG:-}" ]]; then
  PIPELINE_STAGES+=( "fastducc_obsagg_final" )
fi

if [[ "${SHOW_HELP}" == "1" ]]; then
  echo "============================================================================="
  echo " ASKAP high-time-res pipeline"
  echo "============================================================================="
  echo "Usage: ./pipeline.sh [SBID=SBXXXXXX] [CONFIG=/path/to/config.sh] [START_STAGE=stage_name] ..."
  echo ""
  echo "Arguments (KEY=VALUE format):"
  echo "  SBID          Scheduling Block ID (default: ${DEFAULT_SBID:-SB77974})"
  echo "  CONFIG        Path to configuration file (default: config.sh)"
  echo "  BEAMS         Slurm array spec or beam list (e.g. 0-35, 16)"
  echo "  START_STAGE   Stage to start the pipeline from (see list below)"
  echo "  END_STAGE     Stage to end the pipeline at"
  echo "  VERBOSE       Set to 1 to echo submitted command name and job ID to stderr (default: 0)"
  echo "  NO_SYMLINK    Set to 1 to disable uvfits symlinking (default: 0)"
  echo "  DRY_RUN       Set to 1 to simulate submission without actually submitting (default: 0)"
  echo "  USE_CONTINUUM_SELFCAL  Set to 1 to apply continuum scienceData selfcal tables instead of CRACO selfcal loop (default: 0)"
  echo "  CONTINUUM_SELFCAL_IMAGE_MODE  'averaged' (10s imaging + predict) or 'native' (direct native imaging + uvsub) when USE_CONTINUUM_SELFCAL=1 (default: averaged)"
  echo "  ENABLE_SKYMODEL_SELFCAL  Set to 1 to run Round 0 phase-only sky-model selfcal against RACS-low 3 before initial_scratch (default: 1)"
  echo "  CLEANUP_INTERMEDIATES  Set to 1 to delete superseded per-scan MSs after downstream outputs are verified (default: 1)"
  echo "  KEEP_CALB0    Set to 1 to keep *.calB0.ms for re-branching selfcal; 0 to also delete after applycal (default: 1)"
  echo "  FD_PLOT_CANDS_ONLY  Set to 1 to only plot candidates in FastDUCC (default: 0)"
  echo "  FD_NO_VAR_SEARCH    Set to 1 to disable variance search in FastDUCC (default: 0)"
  echo "  FD_NO_BOX_SEARCH    Set to 1 to disable box search in FastDUCC (default: 0)"
  echo ""
  if [[ "${CONFIG_LOADED}" == "1" ]]; then
    echo "Available START_STAGE selections (based on ${CONFIG}):"
  else
    if [[ -n "${CONFIG_CLI:-}" ]]; then
      echo "Note: Specified config file '${CONFIG}' was not found."
    else
      echo "Note: No config file was specified."
    fi
    echo "Showing default pipeline stages. For config-specific help and stages, specify your config file:"
    echo "  ./pipeline.sh CONFIG=path/to/config.sh --help"
    echo ""
    echo "Available START_STAGE selections (default template):"
  fi
  for stage in "${PIPELINE_STAGES[@]}"; do
    echo "  - ${stage}"
  done
  echo "============================================================================="
  exit 0
fi

source "$(dirname "$0")/slurm_helpers.sh"
validate_stages

# =============================================================================
# Data Preparation: symlink from DATA_SRC_ROOT, falling back to CASDA download
# =============================================================================
if [[ "${NO_SYMLINK:-0}" == "0" ]] && [[ "${SHOW_HELP}" == "0" ]]; then
  if should_skip "download" && should_skip "importuvfits" && [[ "${FORCE_SYMLINK:-0}" == "0" && "${FORCE_DOWNLOAD:-0}" == "0" ]]; then
    echo "Stages 'download' and 'importuvfits' are skipped. Skipping UVFITS data preparation."
  else
    # Check if data is already present locally in DATA_ROOT/SBID
    local_has_uvfits=0
    if [[ -d "${DATA_ROOT}/${SBID}" ]]; then
      if [[ -n "$(find "${DATA_ROOT}/${SBID}" -name "*.uvfits" -print -quit 2>/dev/null)" ]]; then
        local_has_uvfits=1
      fi
    fi

    # Check if source data exists on disk to symlink
    src_has_uvfits=0
    if [[ -d "${DATA_SRC_ROOT}/${SBID}" ]]; then
      if [[ -n "$(find "${DATA_SRC_ROOT}/${SBID}" -name "*.uvfits" -print -quit 2>/dev/null)" ]]; then
        src_has_uvfits=1
      fi
    fi

    if [[ "${FORCE_DOWNLOAD:-0}" == "0" && "${FORCE_SYMLINK:-0}" == "0" && "${local_has_uvfits}" == "1" ]]; then
      echo "Data already present in ${DATA_ROOT}/${SBID}. Skipping download/symlink."
    elif [[ "${FORCE_DOWNLOAD:-0}" == "0" && "${src_has_uvfits}" == "1" ]]; then
      echo "Found source data in ${DATA_SRC_ROOT}/${SBID}. Symlinking to ${DATA_ROOT}/${SBID}..."
      if [[ "${DRY_RUN:-0}" == "1" ]]; then
        echo "DRY local: ${SYMLINK_SCRIPT} ${SBID}" >&2
      else
        ${SYMLINK_SCRIPT} "${SBID}"
      fi
    else
      if [[ "${NO_DOWNLOAD:-0}" == "0" ]]; then
        if should_skip "download"; then
          echo "Stage 'download' is skipped. Skipping CASDA download."
        else
          mkdir -p logs
          if [[ "${LOCAL_DOWNLOAD:-0}" == "1" ]]; then
            echo "Source data not found at ${DATA_SRC_ROOT}/${SBID} to symlink. Running CASDA download locally..."
            if [[ "${DRY_RUN:-0}" == "1" ]]; then
              echo "DRY local: ${DL_SCRIPT} ${SBID} ${CASDA_USERNAME} ${DOWNLOAD_WORKERS}" >&2
            else
              ${DL_SCRIPT} "${SBID}" "${CASDA_USERNAME}" "${DOWNLOAD_WORKERS}"
            fi
          else
            echo "Source data not found at ${DATA_SRC_ROOT}/${SBID} to symlink. Submitting CASDA download to ${DOWNLOAD_PARTITION} via Slurm..."
            dl_cmd=( sbatch
                     --partition="${DOWNLOAD_PARTITION}"
                     --job-name="download_${SBID}"
                     --time="${DOWNLOAD_TIME}"
                     --cpus-per-task="${DOWNLOAD_CPUS}"
                     --mem="${DOWNLOAD_MEM}"
                     --output="logs/download_${SBID}_%j.out"
                     --error="logs/download_${SBID}_%j.err"
                     --wait
                     --export=ALL,SBID="${SBID}",CASDA_USERNAME="${CASDA_USERNAME}",DOWNLOAD_WORKERS="${DOWNLOAD_WORKERS}",DATA_ROOT="${DATA_ROOT}",DL_SCRIPT="${DL_SCRIPT}"
                     "${RUN_DOWNLOAD}" )
            if [[ "${DRY_RUN:-0}" == "1" ]]; then
              printf 'DRY sbatch:' >&2
              for token in "${dl_cmd[@]}"; do
                if [[ "$token" =~ [[:space:]] ]]; then
                  printf ' "%s"' "$token" >&2
                else
                  printf ' %s' "$token" >&2
                fi
              done
              printf '\n' >&2
            else
              "${dl_cmd[@]}"
              echo "CASDA download job completed on ${DOWNLOAD_PARTITION}."
            fi
          fi
        fi
      else
        echo "Source data not found at ${DATA_SRC_ROOT}/${SBID} and NO_DOWNLOAD=1. Skipping download."
      fi
    fi
  fi
fi

# -------------------- PIPELINE EXECUTION --------------------
mkdir -p logs plots

# Safely determine the number of chunks at launch time
n_chunks=0
if [[ -n "${FD_CHUNK_GLOB:-}" ]]; then
  if [[ "${FD_CHUNK_GLOB}" == *"combined"* ]]; then
    # Combined mode will produce exactly one combined directory at runtime
    n_chunks=1
  else
    # Scan/chunk mode: count existing chunk directories
    n_chunks=$( ls -d "${DATA_ROOT}/${SBID}"/${FD_CHUNK_GLOB} 2>/dev/null | wc -l )
  fi
fi

if (( n_chunks > 0 ))
then
  CHUNK_ARRAY_SPEC="0-$((n_chunks-1))"
else
  CHUNK_ARRAY_SPEC="0-0"
fi

# Determine BIGARRAY_SPEC from the number of UVFITS matching UVFITS_PATTERN,
# falling back to bandpass-calibrated scan MSs when raw UVFITS have been purged.
n=$( ls -1d "${DATA_ROOT}/${SBID}"/${UVFITS_PATTERN} 2>/dev/null | wc -l || true )
if (( n == 0 )); then
  _fallback_pat="${AVERAGE_INPUT_PATTERN:-${FLAG_CALB0_PATTERN:-20??*/*beam*.20????????????.calB0.ms}}"
  n=$( ls -1d "${DATA_ROOT}/${SBID}"/${_fallback_pat} 2>/dev/null | wc -l || true )
fi
BIGARRAY_SPEC="0-$((n>0 ? n-1 : 0))"

# 2) import uvfits
echo $SBID
echo $DATA_ROOT

NATIVE_ROOT="${NATIVE_OUT_ROOT}/${SBID}/${NATIVE_OUT_SUBDIR}"
CONT_ROOT="${CONT_OUT_ROOT}/${SBID}/${CONT_OUT_SUBDIR}"

#exit
jid_start=""
jid_imp=$( sbatch_submit "importuvfits" "${IMPORT_TIME}" "${IMPORT_CPUS}" "${IMPORT_MEM}" "${BIGARRAY_SPEC}" "${RUN_IMPORT}" "${jid_start}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" UVFITS_PATTERN="${UVFITS_PATTERN}" IMPORT_SCRIPT="${IMPORT_SCRIPT}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" CLOBBER="${CLOBBER}" )
jid_imp=$(chain "$jid_imp" "importuvfits")

jid_quack=$( sbatch_submit "quack_native" "${QUACK_TIME}" "${FLAG_CPUS}" "${QUACK_MEM}" "${ARRAY_SPEC}" "${RUN_QUACK}" "$jid_imp" \
SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${FLAG_QUACK_PATTERN}" SCRIPT_DIR="${SCRIPT_DIR}" CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" )
jid_quack=$( chain "$jid_quack" "quack_native" )

# 3) flag native-resolution MS
jid_fl1=$( sbatch_submit "flag_native" "${FLAG_TIME}" "${FLAG_CPUS}" "${FLAG_MEM}" "${BIGARRAY_SPEC}" "${RUN_FLAG}" "${jid_quack}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${FLAG_NATIVE_PATTERN}" SCRIPT_DIR="${SCRIPT_DIR}" COLUMN="${FLAG_COLUMN}" )
jid_fl1=$(chain "$jid_fl1" "flag_native")

# 4) apply bandpass (B0) to native res


jid_ac1=$( sbatch_submit "bandpass_B0" "${BANDPASS_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_BANDPASS}" "${jid_fl1}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${BANDPASS_INPUT_PATTERN}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" \
           SCRIPT="${BANDPASS_SCRIPT}" CAL_DIR="${BANDPASS_CAL_DIR:-CRACO-Calibration-Tables-${SBID}}" EXTENSION="B0" DELETE_PREVIOUS="--delete-previous" )
jid_ac1=$(chain "$jid_ac1" "bandpass_B0")

# 5) flag after B0
jid_fl2=$( sbatch_submit "flag_calB0" "${FLAG_TIME}" "${FLAG_CPUS}" "${FLAG_MEM}" "${BIGARRAY_SPEC}" "${RUN_FLAG}" "${jid_ac1}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${FLAG_CALB0_PATTERN}" SCRIPT_DIR="${SCRIPT_DIR}" COLUMN="${FLAG_COLUMN}" )
jid_fl2=$(chain "$jid_fl2" "flag_calB0")

if [[ "${USE_CONTINUUM_SELFCAL}" == "1" ]]; then
  # -------------------- Continuum Selfcal Transfer --------------------
  # Apply adapted continuum selfcal solutions directly to native-resolution scans
  cont_calg_tag="calG${cont_calg_idx}"
  final_native_tag="calG${last_idx}"
  jid_cont_apply=$( sbatch_submit "applycal_cont_selfcal_native" "${APPLY_CONT_SELFCAL_TIME:-01:30:00}" "${APPLY_CONT_SELFCAL_CPUS:-4}" "${APPLY_CONT_SELFCAL_MEM:-8G}" "${ARRAY_SPEC}" "${RUN_APPLY_CONT_SELFCAL:-${SCRIPT_DIR}/scripts/slurm/run_apply_continuum_selfcal_beams.sh}" "${jid_fl2}" \
                    SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${APPLYCAL_NATIVE_START_PATTERN}" \
                    SOURCE_CAL_DIR="${CONTINUUM_CALTABLE_DIR:-auto}" \
                    OUTPUT_CAL_DIR="${active_caltable_dir}" \
                    INDEX="${cont_calg_idx}" OUTPUT_SUFFIX="${cont_calg_tag}" \
                    APPLYMODE="${CONTINUUM_SELFCAL_APPLYMODE:-calflag}" \
                    TIME_INTERP="${CONTINUUM_SELFCAL_TIME_INTERP:-linear}" \
                    FREQ_INTERP="${CONTINUUM_SELFCAL_FREQ_INTERP:-nearest}" \
                    FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" \
                    SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${APPLY_CONT_SELFCAL_SCRIPT:-${SCRIPT_DIR}/src/casa/adapt_continuum_caltables.py}" \
                    DELETE_PREVIOUS="${delete_prev_calb0}" )
  jid_cont_apply=$(chain "$jid_cont_apply" "applycal_cont_selfcal_native")

  cont_wsclean_init_opts="${CONTINUUM_SELFCAL_WSCLEAN_INIT_OPTS:-${WSCLEAN_OPTS[0]}}"
  cont_wsclean_final_opts="${CONTINUUM_SELFCAL_WSCLEAN_FINAL_OPTS:-${WSCLEAN_OPTS[7]}}"

  if [[ "${CONTINUUM_SELFCAL_IMAGE_MODE}" == "native" ]]; then
    # Native-resolution imaging mode: concat native scans -> optional RACS sky-model selfcal
    # -> image -> Flint mask -> deep image (populates MODEL_DATA on native_combined MS) -> uvsub_native
    native_calg_scan_pattern="${APPLYCAL_NATIVE_START_PATTERN/calB0/${cont_calg_tag}}"
    native_combined_calg_pattern="${NATIVE_OUT_SUBDIR}/*beam{beam:02d}*.${cont_calg_tag}.ms"

    jid_cat_native=$( sbatch_submit "concat_native" "${CONCAT_NATIVE_TIME}" "${CONCAT_CPUS}" "${CONCAT_MEM}" "${ARRAY_SPEC}" "${RUN_CONCAT}" "${jid_cont_apply}" \
                      SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" OUT_ROOT="${NATIVE_OUT_ROOT}" OUT_SUBDIR="${NATIVE_OUT_SUBDIR}" PATTERN="${native_calg_scan_pattern}" \
                      PYTHON="${CONCAT_PYTHON}" SCRIPT="${CONCAT_SCRIPT}" CONCAT_OPTS="--no-timeaverage" DELETE_PREVIOUS="${delete_prev_intermediates}" )
    jid_cat_native=$(chain "$jid_cat_native" "concat_native")

    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      jid_sc0=$( sbatch_submit "skymodel_selfcal_0" "${SKYMODEL_TIME:-00:45:00}" "${SKYMODEL_CPUS:-4}" "${SKYMODEL_MEM:-12G}" "${ARRAY_SPEC}" "${RUN_SKYMODEL_SELFCAL:-${SCRIPT_DIR}/scripts/slurm/run_skymodel_selfcal_beams.sh}" "${jid_cat_native}" \
                 SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_combined_calg_pattern}" BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" \
                 FLINT_CASA_SIF="${FLINT_CASA_SIF}" FLINT_CALIBRATE_SIF="${FLINT_CALIBRATE_SIF:-${CONTAINER_DIR}/flint-containers_calibrate.sif}" \
                 SKYMODEL_SCRIPT="${SKYMODEL_SCRIPT:-${SCRIPT_DIR}/src/skymodel/skymodel_predict.py}" SELFCAL_SCRIPT="${SELFCAL_SCRIPT}" \
                 SKYMODEL_CATALOGUE_PATH="${SKYMODEL_CATALOGUE_PATH:-${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits}" SKYMODEL_CATALOGUE_FREQ="${SKYMODEL_CATALOGUE_FREQ:-943491000.0}" \
                 SKYMODEL_CATALOGUE_FREQ_COL="${SKYMODEL_CATALOGUE_FREQ_COL:-}" SKYMODEL_CATALOGUE_FREQ_UNIT="${SKYMODEL_CATALOGUE_FREQ_UNIT:-Hz}" \
                 SKYMODEL_CATALOGUE_RA_COL="${SKYMODEL_CATALOGUE_RA_COL:-RA}" SKYMODEL_CATALOGUE_DEC_COL="${SKYMODEL_CATALOGUE_DEC_COL:-DEC}" \
                 SKYMODEL_CATALOGUE_RADEC_UNIT="${SKYMODEL_CATALOGUE_RADEC_UNIT:-deg}" \
                 SKYMODEL_CATALOGUE_FLUX_COL="${SKYMODEL_CATALOGUE_FLUX_COL:-Total_flux}" SKYMODEL_CATALOGUE_FLUX_UNIT="${SKYMODEL_CATALOGUE_FLUX_UNIT:-Jy}" \
                 SKYMODEL_CATALOGUE_NAME_COL="${SKYMODEL_CATALOGUE_NAME_COL:-Gaussian_ID}" \
                 SKYMODEL_CATALOGUE_MAJ_COL="${SKYMODEL_CATALOGUE_MAJ_COL:-DC_Maj}" SKYMODEL_CATALOGUE_MIN_COL="${SKYMODEL_CATALOGUE_MIN_COL:-DC_Min}" \
                 SKYMODEL_CATALOGUE_PA_COL="${SKYMODEL_CATALOGUE_PA_COL:-DC_PA}" SKYMODEL_CATALOGUE_SHAPE_UNIT="${SKYMODEL_CATALOGUE_SHAPE_UNIT:-deg}" \
                 SKYMODEL_CATALOGUE_SIZES_DECONVOLVED="${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED:-true}" \
                 SKYMODEL_CATALOGUE_PSF_MAJ_COL="${SKYMODEL_CATALOGUE_PSF_MAJ_COL:-}" SKYMODEL_CATALOGUE_PSF_MIN_COL="${SKYMODEL_CATALOGUE_PSF_MIN_COL:-}" \
                 SKYMODEL_CATALOGUE_PSF_PA_COL="${SKYMODEL_CATALOGUE_PSF_PA_COL:-}" \
                 SKYMODEL_CATALOGUE_ALPHA_COL="${SKYMODEL_CATALOGUE_ALPHA_COL:-}" SKYMODEL_CATALOGUE_BETA_COL="${SKYMODEL_CATALOGUE_BETA_COL:-}" \
                 SKYMODEL_REF_CAT_DIR="${SKYMODEL_REF_CAT_DIR:-}" SKYMODEL_REF_NAME="${SKYMODEL_REF_NAME:-}" \
                 SKYMODEL_HOLOFILE="${SKYMODEL_HOLOFILE:-auto}" SKYMODEL_HOLOGRAPHY_TAPER="${SKYMODEL_HOLOGRAPHY_TAPER:-true}" \
                 SKYMODEL_ROTATE_PA="${SKYMODEL_ROTATE_PA:-true}" SKYMODEL_ASSUMED_ALPHA="${SKYMODEL_ASSUMED_ALPHA:--0.83}" \
                 SKYMODEL_ASSUMED_BETA="${SKYMODEL_ASSUMED_BETA:-0.0}" SKYMODEL_FLUX_CUTOFF="${SKYMODEL_FLUX_CUTOFF:-0.02}" \
                 SKYMODEL_FWHM_SCALE_CUTOFF="${SKYMODEL_FWHM_SCALE_CUTOFF:-1.0}" SKYMODEL_WRITE_DS9_REGION="${SKYMODEL_WRITE_DS9_REGION:-false}" \
                 SKYMODEL_PREDICT_MODE="${SKYMODEL_PREDICT_MODE:-auto}" \
                 SKYMODEL_SC_SOLINT="${SKYMODEL_SC_SOLINT:-60s}" SKYMODEL_SC_FIELD="${SC_FIELD}" SKYMODEL_SC_SPW="${SC_SPW}" \
                 SKYMODEL_SC_REFANT="${SC_REFANT}" SKYMODEL_SC_COMBINE="${SC_COMBINE}" SKYMODEL_SC_MINSNR="${SKYMODEL_SC_MINSNR:-0.0}" \
                 SKYMODEL_SC_PARANG="${SC_PARANG}" SKYMODEL_SC_PREFIX="${SKYMODEL_SC_PREFIX:-selfcal0_skymodel_p}" \
                 SKYMODEL_SC_PLOT_DIR="plots" SKYMODEL_SC_APPLY_CALWT="${SC_APPLY_CALWT}" \
                 SKYMODEL_SC_NSPWS="${SKYMODEL_SC_NSPWS:-1}" SKYMODEL_SC_UVRANGE="${SKYMODEL_SC_UVRANGE:-${SC_UVRANGE}}" )
      jid_before_cont_img=$(chain "$jid_sc0" "skymodel_selfcal_0")
      native_combined_img_pattern="${NATIVE_OUT_SUBDIR}/*beam{beam:02d}*.selfcal_0.ms"
      native_uvsub_ext="selfcal_0"
    else
      jid_before_cont_img="${jid_cat_native}"
      native_combined_img_pattern="${native_combined_calg_pattern}"
      native_uvsub_ext="${cont_calg_tag}"
    fi

    jid_cont_img_init=$( sbatch_submit "wsclean_cont_selfcal_init" "${CONT_SELFCAL_NATIVE_WSCLEAN_TIME:-02:00:00}" "${WSCLEAN_CPUS}" "${CONT_SELFCAL_NATIVE_WSCLEAN_MEM:-20G}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_before_cont_img}" \
                         SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_combined_img_pattern}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                         IMG_TAG="cont_selfcal_init" INDEX="0" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${cont_wsclean_init_opts}" IGNORE_QC_FAIL="1" )
    jid_cont_img_init=$(chain "$jid_cont_img_init" "wsclean_cont_selfcal_init")

    jid_cont_fm=$( sbatch_submit "flintmask_cont_selfcal" "${CONT_SELFCAL_FM_TIME:-00:15:00}" "${CONT_SELFCAL_FM_CPUS:-1}" "${CONT_SELFCAL_FM_MEM:-2G}" "${ARRAY_SPEC}" "${RUN_CONT_SELFCAL_FLINTMASK:-${RUN_EYEPATCH}}" "${jid_cont_img_init}" \
                   SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_combined_img_pattern}" IMG_TAG="cont_selfcal_init" INDEX="0" \
                   FLOOD_FILL_POSITIVE_SEED_CLIP="${CONT_SELFCAL_SEED_CLIP:-1.1}" \
                   FLOOD_FILL_POSITIVE_FLOOD_CLIP="${CONT_SELFCAL_FLOOD_CLIP:-0.7}" \
                   FLOOD_FILL_MAC_BOX_SIZE="${CONT_SELFCAL_MAC_BOX_SIZE:-350}" \
                   BEAM_SHAPE_ERODE_MIN_RESPONSE="${CONT_SELFCAL_BEAM_ERODE_MIN_RESPONSE:-0.75}" \
                   IGNORE_QC_FAIL="1" )
    jid_cont_fm=$(chain "$jid_cont_fm" "flintmask_cont_selfcal")

    jid_img_final=$( sbatch_submit "wsclean_cont_selfcal_final" "${CONT_SELFCAL_NATIVE_WSCLEAN_TIME:-02:00:00}" "${WSCLEAN_CPUS}" "${CONT_SELFCAL_NATIVE_WSCLEAN_MEM:-20G}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_cont_fm}" \
                     SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_combined_img_pattern}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                     IMG_TAG="${final_img_tag}" INDEX="0" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${cont_wsclean_final_opts}" \
                     FITS_MASK_TAG="cont_selfcal_init" FITS_MASK_INDEX="0" \
                     KEEP_RESIDUALS=1 IGNORE_QC_FAIL="1" )
    jid_img_final=$(chain "$jid_img_final" "wsclean_cont_selfcal_final")

    jid_cp_final=$(
      sbatch_submit "copy_continuum" "${COPY_TIME}" "${COPY_CPUS}" "${COPY_MEM}" \
        "${ARRAY_SPEC}" "${RUN_COPY_CONTINUUM}" "${jid_img_final}" \
        SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" CONT_SRC_SUBDIR="${NATIVE_OUT_SUBDIR}"
    )
    jid_cp_final=$(chain "$jid_cp_final" "copy_continuum")

    jid_uvs_native=$( sbatch_submit "uvsub_native" "${UVSUB_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_UVSUB}" "${jid_img_final}" \
                      SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_combined_img_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" \
                      BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${UVSUB_SCRIPT}" INDEX="0" EXTENSION="${native_uvsub_ext}" OUT_PREFIX="${UVSUB_OUT_PREFIX}" )
    jid_uvs_native=$(chain "$jid_uvs_native" "uvsub_native")

    jid_native_uvsub_ready="${jid_uvs_native}"
  else
    # Averaged continuum imaging mode: average calibrated native scans -> concat
    # -> optional RACS sky-model selfcal -> init image -> Flint mask -> deep image
    # -> optional apply G0 to native scans -> predict model into native scans -> uvsub -> concat_native
    avg_calg_input_pattern="${AVERAGE_INPUT_PATTERN/calB0/${cont_calg_tag}}"
    flag_avg_calg_pattern="${FLAG_AVG_PATTERN/calB0/${cont_calg_tag}}"
    concat_avg_calg_pattern="${CONCAT_AVG_INPUT_PATTERN/calB0/${cont_calg_tag}}"
    wsclean_avg_calg_pattern="${WSCLEAN_PATTERN/calB0/${cont_calg_tag}}"
    cb_native_calg_pattern="${CB_NATIVE_INPUT_PATTERN/calB0/${final_native_tag}}"
    uvsub_native_calg_pattern="${UVSUB_NATIVE_INPUT_PATTERN/calB0/${final_native_tag}}"

    jid_av1=$( sbatch_submit "average" "${AVERAGE_TIME}" "${AVERAGE_CPUS}" "${AVERAGE_MEM}" "${BIGARRAY_SPEC}" "${RUN_AVERAGE}" "${jid_cont_apply}" \
               SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${avg_calg_input_pattern}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${AVERAGE_SCRIPT}" PYTHON="${AVERAGE_PYTHON}" TIMEBIN="${TIMEBIN}" )
    jid_av1=$(chain "$jid_av1" "average")

    jid_fl3=$( sbatch_submit "flag_avg" "${FLAG_TIME}" "${FLAG_CPUS}" "${FLAG_MEM}" "${BIGARRAY_SPEC}" "${RUN_FLAG}" "${jid_av1}" \
               SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${flag_avg_calg_pattern}" SCRIPT_DIR="${SCRIPT_DIR}" COLUMN="${FLAG_COLUMN}" )
    jid_fl3=$(chain "$jid_fl3" "flag_avg")

    jid_cat=$( sbatch_submit "concat" "${CONCAT_CONT_TIME}" "${CONCAT_CPUS}" "${CONCAT_MEM}" "${ARRAY_SPEC}" "${RUN_CONCAT}" "${jid_fl3}" \
               SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" OUT_ROOT="${CONT_OUT_ROOT}" OUT_SUBDIR="${CONT_OUT_SUBDIR}" PATTERN="${concat_avg_calg_pattern}" \
               PYTHON="${CONCAT_PYTHON}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${CONCAT_SCRIPT}" )
    jid_cat=$(chain "$jid_cat" "concat")

    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      jid_sc0=$( sbatch_submit "skymodel_selfcal_0" "${SKYMODEL_TIME:-00:45:00}" "${SKYMODEL_CPUS:-4}" "${SKYMODEL_MEM:-12G}" "${ARRAY_SPEC}" "${RUN_SKYMODEL_SELFCAL:-${SCRIPT_DIR}/scripts/slurm/run_skymodel_selfcal_beams.sh}" "${jid_cat}" \
                 SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${wsclean_avg_calg_pattern}" BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" \
                 FLINT_CASA_SIF="${FLINT_CASA_SIF}" FLINT_CALIBRATE_SIF="${FLINT_CALIBRATE_SIF:-${CONTAINER_DIR}/flint-containers_calibrate.sif}" \
                 SKYMODEL_SCRIPT="${SKYMODEL_SCRIPT:-${SCRIPT_DIR}/src/skymodel/skymodel_predict.py}" SELFCAL_SCRIPT="${SELFCAL_SCRIPT}" \
                 SKYMODEL_CATALOGUE_PATH="${SKYMODEL_CATALOGUE_PATH:-${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits}" SKYMODEL_CATALOGUE_FREQ="${SKYMODEL_CATALOGUE_FREQ:-943491000.0}" \
                 SKYMODEL_CATALOGUE_FREQ_COL="${SKYMODEL_CATALOGUE_FREQ_COL:-}" SKYMODEL_CATALOGUE_FREQ_UNIT="${SKYMODEL_CATALOGUE_FREQ_UNIT:-Hz}" \
                 SKYMODEL_CATALOGUE_RA_COL="${SKYMODEL_CATALOGUE_RA_COL:-RA}" SKYMODEL_CATALOGUE_DEC_COL="${SKYMODEL_CATALOGUE_DEC_COL:-DEC}" \
                 SKYMODEL_CATALOGUE_RADEC_UNIT="${SKYMODEL_CATALOGUE_RADEC_UNIT:-deg}" \
                 SKYMODEL_CATALOGUE_FLUX_COL="${SKYMODEL_CATALOGUE_FLUX_COL:-Total_flux}" SKYMODEL_CATALOGUE_FLUX_UNIT="${SKYMODEL_CATALOGUE_FLUX_UNIT:-Jy}" \
                 SKYMODEL_CATALOGUE_NAME_COL="${SKYMODEL_CATALOGUE_NAME_COL:-Gaussian_ID}" \
                 SKYMODEL_CATALOGUE_MAJ_COL="${SKYMODEL_CATALOGUE_MAJ_COL:-DC_Maj}" SKYMODEL_CATALOGUE_MIN_COL="${SKYMODEL_CATALOGUE_MIN_COL:-DC_Min}" \
                 SKYMODEL_CATALOGUE_PA_COL="${SKYMODEL_CATALOGUE_PA_COL:-DC_PA}" SKYMODEL_CATALOGUE_SHAPE_UNIT="${SKYMODEL_CATALOGUE_SHAPE_UNIT:-deg}" \
                 SKYMODEL_CATALOGUE_SIZES_DECONVOLVED="${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED:-true}" \
                 SKYMODEL_CATALOGUE_PSF_MAJ_COL="${SKYMODEL_CATALOGUE_PSF_MAJ_COL:-}" SKYMODEL_CATALOGUE_PSF_MIN_COL="${SKYMODEL_CATALOGUE_PSF_MIN_COL:-}" \
                 SKYMODEL_CATALOGUE_PSF_PA_COL="${SKYMODEL_CATALOGUE_PSF_PA_COL:-}" \
                 SKYMODEL_CATALOGUE_ALPHA_COL="${SKYMODEL_CATALOGUE_ALPHA_COL:-}" SKYMODEL_CATALOGUE_BETA_COL="${SKYMODEL_CATALOGUE_BETA_COL:-}" \
                 SKYMODEL_REF_CAT_DIR="${SKYMODEL_REF_CAT_DIR:-}" SKYMODEL_REF_NAME="${SKYMODEL_REF_NAME:-}" \
                 SKYMODEL_HOLOFILE="${SKYMODEL_HOLOFILE:-auto}" SKYMODEL_HOLOGRAPHY_TAPER="${SKYMODEL_HOLOGRAPHY_TAPER:-true}" \
                 SKYMODEL_ROTATE_PA="${SKYMODEL_ROTATE_PA:-true}" SKYMODEL_ASSUMED_ALPHA="${SKYMODEL_ASSUMED_ALPHA:--0.83}" \
                 SKYMODEL_ASSUMED_BETA="${SKYMODEL_ASSUMED_BETA:-0.0}" SKYMODEL_FLUX_CUTOFF="${SKYMODEL_FLUX_CUTOFF:-0.02}" \
                 SKYMODEL_FWHM_SCALE_CUTOFF="${SKYMODEL_FWHM_SCALE_CUTOFF:-1.0}" SKYMODEL_WRITE_DS9_REGION="${SKYMODEL_WRITE_DS9_REGION:-false}" \
                 SKYMODEL_PREDICT_MODE="${SKYMODEL_PREDICT_MODE:-auto}" \
                 SKYMODEL_SC_SOLINT="${SKYMODEL_SC_SOLINT:-60s}" SKYMODEL_SC_FIELD="${SC_FIELD}" SKYMODEL_SC_SPW="${SC_SPW}" \
                 SKYMODEL_SC_REFANT="${SC_REFANT}" SKYMODEL_SC_COMBINE="${SC_COMBINE}" SKYMODEL_SC_MINSNR="${SKYMODEL_SC_MINSNR:-0.0}" \
                 SKYMODEL_SC_PARANG="${SC_PARANG}" SKYMODEL_SC_PREFIX="${SKYMODEL_SC_PREFIX:-selfcal0_skymodel_p}" \
                 SKYMODEL_SC_PLOT_DIR="plots" SKYMODEL_SC_APPLY_CALWT="${SC_APPLY_CALWT}" \
                 SKYMODEL_SC_NSPWS="${SKYMODEL_SC_NSPWS:-1}" SKYMODEL_SC_UVRANGE="${SKYMODEL_SC_UVRANGE:-${SC_UVRANGE}}" )
      jid_before_cont_img=$(chain "$jid_sc0" "skymodel_selfcal_0")
      cont_img_pattern="${WSCLEAN_PATTERN/calB0/selfcal_0}"
      uvsub_concat_cont_pattern="${UVSUB_CONCAT_INPUT_PATTERN/calB0/selfcal_0}"
      cb_srclist_cont_pattern="${CB_SOURCE_LIST_PATTERN/calB0/selfcal_0}"
      uvsub_concat_ext="selfcal_0"
    else
      jid_before_cont_img="${jid_cat}"
      cont_img_pattern="${wsclean_avg_calg_pattern}"
      uvsub_concat_cont_pattern="${UVSUB_CONCAT_INPUT_PATTERN/calB0/${cont_calg_tag}}"
      cb_srclist_cont_pattern="${CB_SOURCE_LIST_PATTERN/calB0/${cont_calg_tag}}"
      uvsub_concat_ext="${cont_calg_tag}"
    fi

    jid_cont_img_init=$( sbatch_submit "wsclean_cont_selfcal_init" "${WSCLEAN_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_before_cont_img}" \
                         SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${cont_img_pattern}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                         IMG_TAG="cont_selfcal_init" INDEX="0" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${cont_wsclean_init_opts}" IGNORE_QC_FAIL="1" )
    jid_cont_img_init=$(chain "$jid_cont_img_init" "wsclean_cont_selfcal_init")

    jid_cont_fm=$( sbatch_submit "flintmask_cont_selfcal" "${CONT_SELFCAL_FM_TIME:-00:15:00}" "${CONT_SELFCAL_FM_CPUS:-1}" "${CONT_SELFCAL_FM_MEM:-2G}" "${ARRAY_SPEC}" "${RUN_CONT_SELFCAL_FLINTMASK:-${RUN_EYEPATCH}}" "${jid_cont_img_init}" \
                   SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${cont_img_pattern}" IMG_TAG="cont_selfcal_init" INDEX="0" \
                   FLOOD_FILL_POSITIVE_SEED_CLIP="${CONT_SELFCAL_SEED_CLIP:-1.1}" \
                   FLOOD_FILL_POSITIVE_FLOOD_CLIP="${CONT_SELFCAL_FLOOD_CLIP:-0.7}" \
                   FLOOD_FILL_MAC_BOX_SIZE="${CONT_SELFCAL_MAC_BOX_SIZE:-350}" \
                   BEAM_SHAPE_ERODE_MIN_RESPONSE="${CONT_SELFCAL_BEAM_ERODE_MIN_RESPONSE:-0.75}" \
                   IGNORE_QC_FAIL="1" )
    jid_cont_fm=$(chain "$jid_cont_fm" "flintmask_cont_selfcal")

    jid_img_final=$( sbatch_submit "wsclean_cont_selfcal_final" "${WSCLEAN_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_cont_fm}" \
                     SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${cont_img_pattern}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                     IMG_TAG="${final_img_tag}" INDEX="0" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${cont_wsclean_final_opts}" \
                     FITS_MASK_TAG="cont_selfcal_init" FITS_MASK_INDEX="0" \
                     KEEP_RESIDUALS=1 IGNORE_QC_FAIL="1" )
    jid_img_final=$(chain "$jid_img_final" "wsclean_cont_selfcal_final")

    jid_cp_final=$(
      sbatch_submit "copy_continuum" "${COPY_TIME}" "${COPY_CPUS}" "${COPY_MEM}" \
        "${ARRAY_SPEC}" "${RUN_COPY_CONTINUUM}" "${jid_img_final}" \
        SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" CONT_SRC_SUBDIR="${CONT_OUT_SUBDIR}"
    )
    jid_cp_final=$(chain "$jid_cp_final" "copy_continuum")

    jid_uvsub_concat=$( sbatch_submit "uvsub_concat" "${UVSUB_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_UVSUB}" "${jid_img_final}" \
                        SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${uvsub_concat_cont_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" \
                        BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${UVSUB_SCRIPT}" INDEX="0" EXTENSION="${uvsub_concat_ext}" \
                        OUT_PREFIX="${UVSUB_OUT_PREFIX}" )
    jid_uvsub_concat=$(chain "$jid_uvsub_concat" "uvsub_concat")

    if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
      # Apply Round 0 RACS sky-model phase gains (G0) to continuum-calibrated native scans
      native_calg_in_pattern="${APPLYCAL_NATIVE_START_PATTERN/calB0/${cont_calg_tag}}"
      jid_apply_sm_native=$( sbatch_submit "applycal_skymodel_native" "${APPLYCAL_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_APPLYCAL}" "${jid_img_final}" \
                             SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${native_calg_in_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" \
                             SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${APPLYCAL_SCRIPT}" CAL_DIR="${CONT_OUT_SUBDIR}/${CONT_CALTABLE_DIR:-caltables}" EXTENSION="G0" DELETE_PREVIOUS="${delete_prev_intermediates}" LAST_INDEX="${last_idx}" )
      jid_before_predict=$(chain "$jid_apply_sm_native" "applycal_skymodel_native")
    else
      jid_before_predict="${jid_img_final}"
    fi

    if [[ "${PREDICT_TOOL:-wsclean}" == "wsclean" ]]; then
      predict_native_array="${BIGARRAY_SPEC}"
      predict_native_pattern="${cb_native_calg_pattern//\{beam:02d\}/*}"
    else
      predict_native_array="${ARRAY_SPEC}"
      predict_native_pattern="${cb_native_calg_pattern}"
    fi
    jid_predict_native=$( sbatch_submit "predict_native" "${CB_TIME}" "${CB_CPUS}" "${CB_MEM}" "${predict_native_array}" "${RUN_CB}" "${jid_before_predict}" \
                          SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${predict_native_pattern}" IMG_TAG="${final_img_tag}" OUTPUT_COLUMN="${CB_OUTPUT_COLUMN}" \
                          CB_SUBDIR="${CB_SUBDIR}" CB_SRCLIST_SUBDIR="${CB_SRCLIST_SUBDIR}" SOURCE_LIST_PATTERN="${cb_srclist_cont_pattern}" INDEX="0" NUM_WORKERS="${CB_NUM_WORKERS}" ROW_CHUNKS="${CB_ROW_CHUNKS}" MODEL_CHUNKS="${CB_MODEL_CHUNKS}" \
                          MEMORY_FRACTION="${CB_MEMORY_FRACTION}" CB_DISTRIBUTED="${CB_DISTRIBUTED}" CB_DASK_MODE="${CB_DASK_MODE}" \
                          CB_DASK_LOCAL_NWORKERS="${CB_DASK_LOCAL_NWORKERS}" CB_DASK_LOCAL_WORKER_CPUS="${CB_DASK_LOCAL_WORKER_CPUS}" CB_DASK_LOCAL_WORKER_MEM="${CB_DASK_LOCAL_WORKER_MEM}" \
                          CB_DASK_SLURM_NWORKERS="${CB_DASK_SLURM_NWORKERS}" CB_DASK_SLURM_WORKER_CPUS="${CB_DASK_SLURM_WORKER_CPUS}" CB_DASK_SLURM_WORKER_MEM="${CB_DASK_SLURM_WORKER_MEM}" \
                          CB_DASK_SLURM_WORKER_TIME="${CB_DASK_SLURM_WORKER_TIME}" CB_DASK_SLURM_ACCOUNT="${CB_DASK_SLURM_ACCOUNT}" CB_DASK_SLURM_PARTITION="${CB_DASK_SLURM_PARTITION}" CB_DASK_SLURM_TMP="${CB_DASK_SLURM_TMP}" \
                          SCRIPT_DIR="${SCRIPT_DIR}" CHANNELS_OUT="${WSCLEAN_CHANNELS_OUT}" )
    jid_predict_native=$(chain "$jid_predict_native" "predict_native")

    jid_uvs_native=$( sbatch_submit "uvsub_native" "${UVSUB_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_UVSUB}" "${jid_predict_native}" \
                      SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${uvsub_native_calg_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" \
                      BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${UVSUB_SCRIPT}" INDEX="0" EXTENSION="${final_native_tag}" OUT_PREFIX="${UVSUB_OUT_PREFIX}" DELETE_PREVIOUS="${delete_prev_intermediates}" )
    jid_uvs_native=$(chain "$jid_uvs_native" "uvsub_native")

    jid_cat_native=$( sbatch_submit "concat_native" "${CONCAT_NATIVE_TIME}" "${CONCAT_CPUS}" "${CONCAT_MEM}" "${ARRAY_SPEC}" "${RUN_CONCAT}" "${jid_uvs_native}" \
                      SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" OUT_ROOT="${NATIVE_OUT_ROOT}" OUT_SUBDIR="${NATIVE_OUT_SUBDIR}" PATTERN="${CONCAT_NATIVE_INPUT_PATTERN}" PYTHON="${CONCAT_PYTHON}" SCRIPT="${CONCAT_SCRIPT}" CONCAT_OPTS="--no-timeaverage" DELETE_PREVIOUS="${delete_prev_intermediates}" )
    jid_cat_native=$(chain "$jid_cat_native" "concat_native")

    jid_native_uvsub_ready="${jid_cat_native}"
  fi
else
# 6) average MS
jid_av1=$( sbatch_submit "average" "${AVERAGE_TIME}" "${AVERAGE_CPUS}" "${AVERAGE_MEM}" "${BIGARRAY_SPEC}" "${RUN_AVERAGE}" "${jid_fl2}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${AVERAGE_INPUT_PATTERN}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${AVERAGE_SCRIPT}" PYTHON="${AVERAGE_PYTHON}" TIMEBIN="${TIMEBIN}" )
jid_av1=$(chain "$jid_av1" "average")

# 7) flag averaged MS
jid_fl3=$( sbatch_submit "flag_avg" "${FLAG_TIME}" "${FLAG_CPUS}" "${FLAG_MEM}" "${BIGARRAY_SPEC}" "${RUN_FLAG}" "${jid_av1}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${FLAG_AVG_PATTERN}" SCRIPT_DIR="${SCRIPT_DIR}" COLUMN="${FLAG_COLUMN}" )
jid_fl3=$(chain "$jid_fl3" "flag_avg")

# 8) concat beams (averaged)
jid_cat=$( sbatch_submit "concat" "${CONCAT_CONT_TIME}" "${CONCAT_CPUS}" "${CONCAT_MEM}" "${ARRAY_SPEC}" "${RUN_CONCAT}" "${jid_fl3}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" OUT_ROOT="${CONT_OUT_ROOT}" OUT_SUBDIR="${CONT_OUT_SUBDIR}" PATTERN="${CONCAT_AVG_INPUT_PATTERN}" \
           PYTHON="${CONCAT_PYTHON}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${CONCAT_SCRIPT}" )
jid_cat=$(chain "$jid_cat" "concat")

# -------------------- Imaging / Mask / Predict / Selfcal (looped) --------------------
# We operate on concatenated MS: *beam{beam:02d}.avg.calB0.ms
# Optional Round 0 sky-model self-calibration (G0 -> selfcal_0.ms)
if [[ "${ENABLE_SKYMODEL_SELFCAL}" == "1" ]]; then
  jid_sc0=$( sbatch_submit "skymodel_selfcal_0" "${SKYMODEL_TIME:-00:45:00}" "${SKYMODEL_CPUS:-4}" "${SKYMODEL_MEM:-12G}" "${ARRAY_SPEC}" "${RUN_SKYMODEL_SELFCAL:-${SCRIPT_DIR}/scripts/slurm/run_skymodel_selfcal_beams.sh}" "${jid_cat}" \
             SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" \
             FLINT_CASA_SIF="${FLINT_CASA_SIF}" FLINT_CALIBRATE_SIF="${FLINT_CALIBRATE_SIF:-${CONTAINER_DIR}/flint-containers_calibrate.sif}" \
             SKYMODEL_SCRIPT="${SKYMODEL_SCRIPT:-${SCRIPT_DIR}/src/skymodel/skymodel_predict.py}" SELFCAL_SCRIPT="${SELFCAL_SCRIPT}" \
             SKYMODEL_CATALOGUE_PATH="${SKYMODEL_CATALOGUE_PATH:-${SCRIPT_DIR}/catalogues/RACS-low3_flint_components.fits}" SKYMODEL_CATALOGUE_FREQ="${SKYMODEL_CATALOGUE_FREQ:-943491000.0}" \
             SKYMODEL_CATALOGUE_FREQ_COL="${SKYMODEL_CATALOGUE_FREQ_COL:-}" SKYMODEL_CATALOGUE_FREQ_UNIT="${SKYMODEL_CATALOGUE_FREQ_UNIT:-Hz}" \
             SKYMODEL_CATALOGUE_RA_COL="${SKYMODEL_CATALOGUE_RA_COL:-RA}" SKYMODEL_CATALOGUE_DEC_COL="${SKYMODEL_CATALOGUE_DEC_COL:-DEC}" \
             SKYMODEL_CATALOGUE_RADEC_UNIT="${SKYMODEL_CATALOGUE_RADEC_UNIT:-deg}" \
             SKYMODEL_CATALOGUE_FLUX_COL="${SKYMODEL_CATALOGUE_FLUX_COL:-Total_flux}" SKYMODEL_CATALOGUE_FLUX_UNIT="${SKYMODEL_CATALOGUE_FLUX_UNIT:-Jy}" \
             SKYMODEL_CATALOGUE_NAME_COL="${SKYMODEL_CATALOGUE_NAME_COL:-Gaussian_ID}" \
             SKYMODEL_CATALOGUE_MAJ_COL="${SKYMODEL_CATALOGUE_MAJ_COL:-DC_Maj}" SKYMODEL_CATALOGUE_MIN_COL="${SKYMODEL_CATALOGUE_MIN_COL:-DC_Min}" \
             SKYMODEL_CATALOGUE_PA_COL="${SKYMODEL_CATALOGUE_PA_COL:-DC_PA}" SKYMODEL_CATALOGUE_SHAPE_UNIT="${SKYMODEL_CATALOGUE_SHAPE_UNIT:-deg}" \
             SKYMODEL_CATALOGUE_SIZES_DECONVOLVED="${SKYMODEL_CATALOGUE_SIZES_DECONVOLVED:-true}" \
             SKYMODEL_CATALOGUE_PSF_MAJ_COL="${SKYMODEL_CATALOGUE_PSF_MAJ_COL:-}" SKYMODEL_CATALOGUE_PSF_MIN_COL="${SKYMODEL_CATALOGUE_PSF_MIN_COL:-}" \
             SKYMODEL_CATALOGUE_PSF_PA_COL="${SKYMODEL_CATALOGUE_PSF_PA_COL:-}" \
             SKYMODEL_CATALOGUE_ALPHA_COL="${SKYMODEL_CATALOGUE_ALPHA_COL:-}" SKYMODEL_CATALOGUE_BETA_COL="${SKYMODEL_CATALOGUE_BETA_COL:-}" \
             SKYMODEL_REF_CAT_DIR="${SKYMODEL_REF_CAT_DIR:-}" SKYMODEL_REF_NAME="${SKYMODEL_REF_NAME:-}" \
             SKYMODEL_HOLOFILE="${SKYMODEL_HOLOFILE:-auto}" SKYMODEL_HOLOGRAPHY_TAPER="${SKYMODEL_HOLOGRAPHY_TAPER:-true}" \
             SKYMODEL_ROTATE_PA="${SKYMODEL_ROTATE_PA:-true}" SKYMODEL_ASSUMED_ALPHA="${SKYMODEL_ASSUMED_ALPHA:--0.83}" \
             SKYMODEL_ASSUMED_BETA="${SKYMODEL_ASSUMED_BETA:-0.0}" SKYMODEL_FLUX_CUTOFF="${SKYMODEL_FLUX_CUTOFF:-0.02}" \
             SKYMODEL_FWHM_SCALE_CUTOFF="${SKYMODEL_FWHM_SCALE_CUTOFF:-1.0}" SKYMODEL_WRITE_DS9_REGION="${SKYMODEL_WRITE_DS9_REGION:-false}" \
             SKYMODEL_PREDICT_MODE="${SKYMODEL_PREDICT_MODE:-auto}" \
             SKYMODEL_SC_SOLINT="${SKYMODEL_SC_SOLINT:-60s}" SKYMODEL_SC_FIELD="${SC_FIELD}" SKYMODEL_SC_SPW="${SC_SPW}" \
             SKYMODEL_SC_REFANT="${SC_REFANT}" SKYMODEL_SC_COMBINE="${SC_COMBINE}" SKYMODEL_SC_MINSNR="${SKYMODEL_SC_MINSNR:-0.0}" \
             SKYMODEL_SC_PARANG="${SC_PARANG}" SKYMODEL_SC_PREFIX="${SKYMODEL_SC_PREFIX:-selfcal0_skymodel_p}" \
             SKYMODEL_SC_PLOT_DIR="plots" SKYMODEL_SC_APPLY_CALWT="${SC_APPLY_CALWT}" \
             SKYMODEL_SC_NSPWS="${SKYMODEL_SC_NSPWS:-1}" SKYMODEL_SC_UVRANGE="${SKYMODEL_SC_UVRANGE:-${SC_UVRANGE}}" )
  jid_before_init=$(chain "$jid_sc0" "skymodel_selfcal_0")
else
  jid_before_init="${jid_cat}"
fi

# Initial scratch image/mask/predict before the rounds loop
wsclean_opts_init="${WSCLEAN_OPTS[0]}"

jid_img_init=$( sbatch_submit "wsclean_initial_scratch" "${WSCLEAN_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_before_init}" \
                SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                IMG_TAG="initial_scratch" INDEX="$(( SC_INDEX[0]-1 ))" USE_SELFCAL_0="${ENABLE_SKYMODEL_SELFCAL}" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${wsclean_opts_init}" )
jid_img_init=$(chain "$jid_img_init" "wsclean_initial_scratch")

jid_fm_init=$( sbatch_submit "eyepatch_initial_scratch" "${EP_TIME}" "${EP_CPUS}" "${EP_MEM}" "${ARRAY_SPEC}" "${RUN_EYEPATCH}" "${jid_img_init}" \
               SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" IMG_TAG="${IMG_TAGS[0]}" INDEX="$(( SC_INDEX[0]-1 ))" USE_SELFCAL_0="${ENABLE_SKYMODEL_SELFCAL}" \
               FLOOD_FILL_POSITIVE_SEED_CLIP="${EYEPATCH_SEED_CLIP[0]}" \
               FLOOD_FILL_POSITIVE_FLOOD_CLIP="${EYEPATCH_FLOOD_CLIP[0]}" \
               FLOOD_FILL_MAC_BOX_SIZE="${EYEPATCH_MAC_BOX_SIZE[0]}" \
               BEAM_SHAPE_ERODE_MIN_RESPONSE="${EYEPATCH_BEAM_ERODE_MIN_RESPONSE[0]}" \
               BEAM_SHAPE_ERODE_SCALES="${EYEPATCH_CLEAN_SCALES[0]:-}" \
               FLOOD_FILL_MAC_ADAPTIVE_STEP_FACTOR="${EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR[0]}" )
jid_fm_init=$(chain "$jid_fm_init" "eyepatch_initial_scratch")

  # DON'T NEED TO DO CRYSTALBALL IF WSCLEAN RUNS WITH MGAIN
# jid_cb_init=$( sbatch_submit "cb_predict" "${CB_TIME}" "${CB_CPUS}" "${CB_MEM}" "${ARRAY_SPEC}" "${RUN_CB}" "${jid_fm_init}" \
#                SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" IMG_TAG="${IMG_TAGS[0]}" OUTPUT_COLUMN="${CB_OUTPUT_COLUMN}" \
#                INDEX="$(( SC_INDEX[0]-1 ))" SOURCE_LIST_PATTERN="${CB_SOURCE_LIST_PATTERN}" NUM_WORKERS="${CB_NUM_WORKERS}" ROW_CHUNKS="${CB_ROW_CHUNKS}" \
#                MODEL_CHUNKS="${CB_MODEL_CHUNKS}" MEMORY_FRACTION="${CB_MEMORY_FRACTION}" CB_DISTRIBUTED="${CB_DISTRIBUTED}" CB_DASK_NWORKERS="${CB_DASK_NWORKERS}" \
#                CB_DASK_WORKER_CPUS="${CB_DASK_WORKER_CPUS}" CB_DASK_WORKER_MEM="${CB_DASK_WORKER_MEM}" )
# jid_cb_prev=$(chain "$jid_cb_init" "cb_initial_scratch")
jid_fm_prev=$(chain "$jid_fm_init" "eyepatch_initial_scratch")

# Loop over selfcal rounds 1..N using arrays
for r in "${!SC_INDEX[@]}"; do
  idx="${SC_INDEX[$r]}"
  img_tag="${IMG_TAGS[$((r+1))]}"           # selfcal_1..selfcal_6
  prev_tag="${IMG_TAGS[$r]}"                # previous tag for FITS mask reference
  stage_idx=$((r+1))
  opts="${WSCLEAN_OPTS[${stage_idx}]:-${WSCLEAN_OPTS[$r]}}"
  nspws_val="${SC_NSPWS[$r]:-16}"

  # Image with mask from previous round
  jid_img=$( sbatch_submit "wsclean_${img_tag}" "${WSCLEAN_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_fm_prev}" \
             SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" IMG_TAG="${img_tag}" \
             INDEX="$(( idx-1 ))" USE_SELFCAL_0="${ENABLE_SKYMODEL_SELFCAL}" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${opts}" FITS_MASK_TAG="${prev_tag}" )
  jid_img=$(chain "$jid_img" "wsclean_${img_tag}")

  # Build mask
  jid_fm=$( sbatch_submit "eyepatch_${img_tag}" "${EP_TIME}" "${EP_CPUS}" "${EP_MEM}" "${ARRAY_SPEC}" "${RUN_EYEPATCH}" "${jid_img}" \
            SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" IMG_TAG="${img_tag}" INDEX="$(( idx-1 ))" USE_SELFCAL_0="${ENABLE_SKYMODEL_SELFCAL}" \
            FLOOD_FILL_POSITIVE_SEED_CLIP="${EYEPATCH_SEED_CLIP[${stage_idx}]}" \
            FLOOD_FILL_POSITIVE_FLOOD_CLIP="${EYEPATCH_FLOOD_CLIP[${stage_idx}]}" \
            FLOOD_FILL_MAC_BOX_SIZE="${EYEPATCH_MAC_BOX_SIZE[${stage_idx}]}" \
            BEAM_SHAPE_ERODE_MIN_RESPONSE="${EYEPATCH_BEAM_ERODE_MIN_RESPONSE[${stage_idx}]}" \
            BEAM_SHAPE_ERODE_SCALES="${EYEPATCH_CLEAN_SCALES[${stage_idx}]:-}" \
            FLOOD_FILL_MAC_ADAPTIVE_STEP_FACTOR="${EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR[${stage_idx}]}" )
  jid_fm=$(chain "$jid_fm" "eyepatch_${img_tag}")

  # DON'T NEED TO DO CRYSTALBALL IF WSCLEAN RUNS WITH MGAIN
  # # Predict
  # jid_cb=$( sbatch_submit "cb_predict" "${CB_TIME}" "${CB_CPUS}" "${CB_MEM}" "${ARRAY_SPEC}" "${RUN_CB}" "${jid_fm}" \
  #           SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" IMG_TAG="${img_tag}" OUTPUT_COLUMN="${CB_OUTPUT_COLUMN}" \
  #           INDEX="$(( idx-1 ))" SOURCE_LIST_PATTERN="${CB_SOURCE_LIST_PATTERN}" NUM_WORKERS="${CB_NUM_WORKERS}" ROW_CHUNKS="${CB_ROW_CHUNKS}" MODEL_CHUNKS="${CB_MODEL_CHUNKS}" \
  #           MEMORY_FRACTION="${CB_MEMORY_FRACTION}" CB_DISTRIBUTED="${CB_DISTRIBUTED}" CB_DASK_NWORKERS="${CB_DASK_NWORKERS}" \
  #           CB_DASK_WORKER_CPUS="${CB_DASK_WORKER_CPUS}" CB_DASK_WORKER_MEM="${CB_DASK_WORKER_MEM}" )
  # jid_cb=$(chain "$jid_cb" "cb_${img_tag}")

  # Self-cal (mode/solint from arrays)
  jid_sc=$( sbatch_submit "selfcal_${img_tag}" "${SC_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_SELFCAL}" "${jid_fm}" \
            SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" \
            SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${SELFCAL_SCRIPT}" INDEX="${idx}" USE_SELFCAL_0="${ENABLE_SKYMODEL_SELFCAL}" CALMODE="${SC_CALMODE[$r]}" SOLINT="${SC_SOLINT[$r]}" \
            FIELD="${SC_FIELD}" SPW="${SC_SPW}" REFANT="${SC_REFANT}" COMBINE="${SC_COMBINE}" MINSNR="${SC_MINSNR}" PARANG="${SC_PARANG}" \
            CALTABLE_PREFIX="${SC_PREFIX[$r]}" PLOT_DIR="plots" APPLY_CALWT="${SC_APPLY_CALWT}" NSPWS="${nspws_val}" SC_UVRANGE="${SC_UVRANGE}" )

  do_flag=0
  if [[ "${SC_CALMODE[$r]}" == "ap" ]]; then
    do_flag=1
  elif [[ "${SC_CALMODE[$((r+1))]:-}" == "ap" ]]; then
    do_flag=1
  fi

  if (( do_flag == 1 )); then
    flag_pattern="${FLAG_SELFCAL_PATTERN//\{index\}/${idx}}"
    jid_sc_flag=$( sbatch_submit "flag_selfcal_${img_tag}" "${FLAG_TIME}" "${FLAG_CPUS}" "${FLAG_MEM}" "${ARRAY_SPEC}" "${RUN_FLAG}" "${jid_sc}" \
                  SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${flag_pattern}" SCRIPT_DIR="${SCRIPT_DIR}" COLUMN="${FLAG_COLUMN}" )
    jid_fm_prev=$(chain "$jid_sc_flag" "flag_selfcal_${img_tag}")
  else
    jid_fm_prev=$(chain "$jid_sc" "selfcal_${img_tag}")
  fi
done

# Final image/mask after last A+P round
last_idx="${SC_INDEX[$((${#SC_INDEX[@]}-1))]}"
final_stage_idx="${last_idx}"
final_opts="${WSCLEAN_OPTS[${final_stage_idx}]}"

jid_img_final=$( sbatch_submit "wsclean_${IMG_TAGS[${last_idx}]}_final" "${WSCLEAN_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_fm_prev}" \
                 SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                 IMG_TAG="${IMG_TAGS[${last_idx}]}" INDEX="${last_idx}" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${final_opts}" FITS_MASK_TAG="${IMG_TAGS[${last_idx}]}" \
                 KEEP_RESIDUALS=1 IGNORE_QC_FAIL="1" )
jid_img_final=$(chain "$jid_img_final" "wsclean_${IMG_TAGS[${last_idx}]}_final")

jid_cp_final=$(
  sbatch_submit "copy_continuum" "${COPY_TIME}" "${COPY_CPUS}" "${COPY_MEM}" \
    "${ARRAY_SPEC}" "${RUN_COPY_CONTINUUM}" "${jid_img_final}" \
    SBID="${SBID}" DATA_ROOT="${DATA_ROOT}"
)
jid_cp_final=$(chain "$jid_cp_final" "copy_continuum")

# don't care about the copy_continuum job for the purposes of dependencies
jid_fm_final=$( sbatch_submit "eyepatch_${IMG_TAGS[${last_idx}]}_final" "${EP_TIME}" "${EP_CPUS}" "${EP_MEM}" "${ARRAY_SPEC}" "${RUN_EYEPATCH}" "${jid_img_final}" \
                SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_PATTERN}" IMG_TAG="${IMG_TAGS[${last_idx}]}" INDEX="${last_idx}" \
                FLOOD_FILL_POSITIVE_SEED_CLIP="${EYEPATCH_SEED_CLIP[${final_stage_idx}]}" \
                FLOOD_FILL_POSITIVE_FLOOD_CLIP="${EYEPATCH_FLOOD_CLIP[${final_stage_idx}]}" \
                FLOOD_FILL_MAC_BOX_SIZE="${EYEPATCH_MAC_BOX_SIZE[${final_stage_idx}]}" \
                BEAM_SHAPE_ERODE_MIN_RESPONSE="${EYEPATCH_BEAM_ERODE_MIN_RESPONSE[${final_stage_idx}]}" \
                BEAM_SHAPE_ERODE_SCALES="${EYEPATCH_CLEAN_SCALES[${final_stage_idx}]:-}" \
                FLOOD_FILL_MAC_ADAPTIVE_STEP_FACTOR="${EYEPATCH_MAC_ADAPTIVE_STEP_FACTOR[${final_stage_idx}]}" \
                IGNORE_QC_FAIL="1" )
jid_fm_final=$(chain "$jid_fm_final" "eyepatch_${IMG_TAGS[${last_idx}]}_final")

# UVSUB on concatenated self-cal result (original: G6 inputs + ext B0)
jid_uvsub_concat=$( sbatch_submit "uvsub_concat" "${UVSUB_TIME}" "${SC_CPUS}" "${SC_MEM}" "${ARRAY_SPEC}" "${RUN_UVSUB}" "${jid_fm_final}" \
                    SELFCAL="1" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${UVSUB_CONCAT_INPUT_PATTERN}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" \
                    BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${UVSUB_SCRIPT}" INDEX="${last_idx}" EXTENSION="B0" \
                    OUT_PREFIX="${UVSUB_OUT_PREFIX}" )
jid_uvsub_concat=$(chain "$jid_uvsub_concat" "uvsub_concat")

# -------------------- Apply selfcal to native res, predict, uvsub --------------------
jid_prev="$jid_uvsub_concat"

#link caltables to native-res directory for applycal script
_caltable_link="${CONT_OUT_ROOT}/${SBID}/${active_caltable_dir}"
_caltable_src="${CONT_OUT_ROOT}/${SBID}/${CONT_OUT_SUBDIR}/${active_caltable_dir}"
if [[ "${DRY_RUN:-0}" == "1" ]]; then
  echo "DRY local: ln -sf ${_caltable_src} ${CONT_OUT_ROOT}/${SBID}" >&2
else
  if [[ -d "${_caltable_link}" ]]; then
    echo "Caltable symlink already exists and is valid: ${_caltable_link}"
  elif [[ -L "${_caltable_link}" ]]; then
    echo "WARN: Dangling symlink at ${_caltable_link}, replacing"
    ln -sf "${_caltable_src}" "${CONT_OUT_ROOT}/${SBID}"
  else
    ln -s "${_caltable_src}" "${CONT_OUT_ROOT}/${SBID}"
  fi
fi

# Applycal loop on native-res: apply all calG<i> (1 task per scan x beam via BIGARRAY_SPEC)
applycal_pattern="${APPLYCAL_NATIVE_START_PATTERN//\{beam:02d\}/*}"
jid_applycal=$( sbatch_submit "applycal_native" "${APPLYCAL_TIME}" "${SC_CPUS}" "${SC_MEM}" "${BIGARRAY_SPEC}" "${RUN_APPLYCAL}" "${jid_uvsub_concat}" \
                 SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${applycal_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" BIND_SRC="${BIND_SRC}" \
                 SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${APPLYCAL_SCRIPT}" CAL_DIR="${active_caltable_dir}" EXTENSION="G*" DELETE_PREVIOUS="${delete_prev_calb0}" LAST_INDEX="${last_idx}" )
jid_applycal=$(chain "$jid_applycal" "applycal_native")

# Predict from 2h continuum model onto native res (pattern is last produced calG<last_idx>)
# When PREDICT_TOOL=wsclean, parallelise 1 task per scan x beam via BIGARRAY_SPEC.
if [[ "${PREDICT_TOOL:-wsclean}" == "wsclean" ]]; then
  predict_native_array="${BIGARRAY_SPEC}"
  predict_native_pattern="${CB_NATIVE_INPUT_PATTERN//\{beam:02d\}/*}"
else
  predict_native_array="${ARRAY_SPEC}"
  predict_native_pattern="${CB_NATIVE_INPUT_PATTERN}"
fi
jid_predict_native=$( sbatch_submit "predict_native" "${CB_TIME}" "${CB_CPUS}" "${CB_MEM}" "${predict_native_array}" "${RUN_CB}" "${jid_applycal}" \
                 SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${predict_native_pattern}" IMG_TAG="${final_img_tag}" OUTPUT_COLUMN="${CB_OUTPUT_COLUMN}" \
                 CB_SUBDIR="${CB_SUBDIR}" CB_SRCLIST_SUBDIR="${CB_SRCLIST_SUBDIR}" SOURCE_LIST_PATTERN="${CB_SOURCE_LIST_PATTERN}" INDEX="${last_idx}" NUM_WORKERS="${CB_NUM_WORKERS}" ROW_CHUNKS="${CB_ROW_CHUNKS}" MODEL_CHUNKS="${CB_MODEL_CHUNKS}" \
                 MEMORY_FRACTION="${CB_MEMORY_FRACTION}" CB_DISTRIBUTED="${CB_DISTRIBUTED}" CB_DASK_MODE="${CB_DASK_MODE}" \
                 CB_DASK_LOCAL_NWORKERS="${CB_DASK_LOCAL_NWORKERS}" CB_DASK_LOCAL_WORKER_CPUS="${CB_DASK_LOCAL_WORKER_CPUS}" CB_DASK_LOCAL_WORKER_MEM="${CB_DASK_LOCAL_WORKER_MEM}" \
                 CB_DASK_SLURM_NWORKERS="${CB_DASK_SLURM_NWORKERS}" CB_DASK_SLURM_WORKER_CPUS="${CB_DASK_SLURM_WORKER_CPUS}" CB_DASK_SLURM_WORKER_MEM="${CB_DASK_SLURM_WORKER_MEM}" \
                 CB_DASK_SLURM_WORKER_TIME="${CB_DASK_SLURM_WORKER_TIME}" CB_DASK_SLURM_ACCOUNT="${CB_DASK_SLURM_ACCOUNT}" CB_DASK_SLURM_PARTITION="${CB_DASK_SLURM_PARTITION}" CB_DASK_SLURM_TMP="${CB_DASK_SLURM_TMP}" \
                 SCRIPT_DIR="${SCRIPT_DIR}" CHANNELS_OUT="${WSCLEAN_CHANNELS_OUT}" )
jid_predict_native=$(chain "$jid_predict_native" "predict_native")

# UVSUB on native res (G${last_idx} calibrated, 1 task per scan x beam via BIGARRAY_SPEC)
uvsub_native_pattern="${UVSUB_NATIVE_INPUT_PATTERN//\{beam:02d\}/*}"
jid_uvs_native=$( sbatch_submit "uvsub_native" "${UVSUB_TIME}" "${SC_CPUS}" "${SC_MEM}" "${BIGARRAY_SPEC}" "${RUN_UVSUB}" "${jid_predict_native}" \
                  SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${uvsub_native_pattern}" FLINT_CASA_SIF="${FLINT_CASA_SIF}" \
                  BIND_SRC="${BIND_SRC}" SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${UVSUB_SCRIPT}" INDEX="${last_idx}" EXTENSION="G${last_idx}" OUT_PREFIX="${UVSUB_OUT_PREFIX}" DELETE_PREVIOUS="${delete_prev_intermediates}" )
jid_uvs_native=$(chain "$jid_uvs_native" "uvsub_native")

# 8) concat scans (native)
jid_cat_native=$( sbatch_submit "concat_native" "${CONCAT_NATIVE_TIME}" "${CONCAT_CPUS}" "${CONCAT_MEM}" "${ARRAY_SPEC}" "${RUN_CONCAT}" "${jid_uvs_native}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" OUT_ROOT="${NATIVE_OUT_ROOT}" OUT_SUBDIR="${NATIVE_OUT_SUBDIR}" PATTERN="${CONCAT_NATIVE_INPUT_PATTERN}" PYTHON="${CONCAT_PYTHON}" SCRIPT="${CONCAT_SCRIPT}" CONCAT_OPTS="--no-timeaverage" DELETE_PREVIOUS="${delete_prev_intermediates}" )
jid_cat_native=$(chain "$jid_cat_native" "concat_native")

jid_native_uvsub_ready="${jid_cat_native}"
fi

# quick image of native concatenated uvsubbed visibilities
jid_wsclean_native=$( sbatch_submit "wsclean_native" "${WSCLEAN_NATIVE_TIME}" "${WSCLEAN_CPUS}" "${WSCLEAN_NATIVE_MEM}" "${ARRAY_SPEC}" "${RUN_WSCLEAN}" "${jid_native_uvsub_ready}" \
                      SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${WSCLEAN_NATIVE_PATTERN}" FLINT_WSCLEAN_SIF="${FLINT_WSCLEAN_SIF}" \
                      IMG_TAG="native_uvsub" INDEX="0" BIND_SRC="${BIND_SRC}" WSCLEAN_OPTS="${WSCLEAN_NATIVE_OPTS}" )
jid_wsclean_native=$(chain "$jid_wsclean_native" "wsclean_native")

# fastducc on uvsubbed native MS
fd_device="${FD_DEVICE:-cpu}"
fd_engine="${FD_ENGINE:-wgridder}"
fd_product_format="${FD_PRODUCT_FORMAT:-hdf5}"
fd_time="${FD_TIME}"
fd_cpus="${FD_CPUS}"
fd_mem="${FD_MEM}"
fd_chunk_size="${FD_CHUNK_SIZE:-512}"
fd_parallel_mode="${FD_PARALLEL_MODE:-dask-slurm}"
fd_array_spec="${ARRAY_SPEC}"

_prev_slurm_partition="${SLURM_PARTITION:-}"
_prev_slurm_gres="${SLURM_GRES:-}"

if [[ "${fd_device}" == "cuda" ]]; then
  fd_time="${FD_GPU_TIME:-02:00:00}"
  fd_cpus="${FD_GPU_CPUS:-4}"
  fd_mem="${FD_GPU_MEM:-32G}"
  fd_chunk_size="${FD_GPU_CHUNK_SIZE:-2048}"
  fd_parallel_mode="serial"
  [[ "${fd_engine}" == "wgridder" ]] && fd_engine="direct_raster"
  if [[ -n "${FD_GPU_ARRAY_CONCURRENCY:-}" && "${FD_GPU_ARRAY_CONCURRENCY}" != "0" ]]; then
    fd_array_spec="${ARRAY_SPEC}%${FD_GPU_ARRAY_CONCURRENCY}"
  fi
  _prev_sbatch_partition="${SBATCH_PARTITION:-}"
  if [[ -n "${FD_GPU_PARTITION:-}" ]]; then
    export SLURM_PARTITION="${FD_GPU_PARTITION}"
  else
    unset SLURM_PARTITION SBATCH_PARTITION
  fi
  export SLURM_GRES="${FD_GPU_GRES:?FD_GPU_GRES must be set in CONFIG}"
else
  if [[ -n "${FD_ARRAY_CONCURRENCY:-}" ]]; then
    fd_array_spec="${ARRAY_SPEC}%${FD_ARRAY_CONCURRENCY}"
  fi
fi

jid_fastducc=$( sbatch_submit "fastducc" "${fd_time}" "${fd_cpus}" "${fd_mem}" "${fd_array_spec}" "${RUN_FASTDUCC}" "${jid_native_uvsub_ready}" \
                SELFCAL="0" SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" PATTERN="${FASTDUCC_INPUT_PATTERN}" BIND_SRC="${BIND_SRC}" INDEX="${last_idx}" \
                FD_WORKER_TIME="${FD_WORKER_TIME}" EXTENSION="G${last_idx}" \
                FD_NO_VAR_SEARCH="${FD_NO_VAR_SEARCH}" FD_NO_BOX_SEARCH="${FD_NO_BOX_SEARCH}" FD_PLOT_CANDS_ONLY="${FD_PLOT_CANDS_ONLY}" \
                NO_VAR_SEARCH="${FD_NO_VAR_SEARCH}" NO_BOX_SEARCH="${FD_NO_BOX_SEARCH}" PLOT_CANDS_ONLY="${FD_PLOT_CANDS_ONLY}" \
                FD_ENABLE_LOCAL_STATS="${FD_ENABLE_LOCAL_STATS}" FD_LOCAL_BOX_SIZE="${FD_LOCAL_BOX_SIZE}" \
                FD_ENABLE_VAR_CHUNK="${FD_ENABLE_VAR_CHUNK:-1}" FD_ENABLE_VAR_SCAN="${FD_ENABLE_VAR_SCAN:-1}" FD_ENABLE_VAR_OBS="${FD_ENABLE_VAR_OBS:-1}" \
                FD_CHUNK_SIZE="${fd_chunk_size}" \
                FD_PARALLEL_MODE="${fd_parallel_mode}" \
                FD_DASK_WORKERS="${FD_DASK_WORKERS:-16}" \
                FD_SLURM_CORES_PER_WORKER="${FD_SLURM_CORES_PER_WORKER:-1}" \
                FD_SLURM_MEM="${FD_SLURM_MEM:-32GB}" \
                FD_DM="${FD_DM:-}" FD_DM_LIST="${FD_DM_LIST:-}" \
                FD_DM_MIN="${FD_DM_MIN:-0.0}" FD_DM_MAX="${FD_DM_MAX:-1000.0}" FD_DM_TOL="${FD_DM_TOL:-1.25}" \
                FD_DEDISP_MODE="${FD_DEDISP_MODE:-subbanded}" FD_NSUBBANDS="${FD_NSUBBANDS:-16}" \
                FD_DEVICE="${fd_device}" FD_ENGINE="${fd_engine}" FD_PRODUCT_FORMAT="${fd_product_format}" \
                FD_DEFER_SUMMARY_PLOTS="${FD_DEFER_SUMMARY_PLOTS:-1}" \
                FD_RASTER_MODE="${FD_RASTER_MODE:-wgridder}" FD_PAD_RADIUS="${FD_PAD_RADIUS:-6}" \
                FD_GPU_C2R_BATCH_SIZE="${FD_GPU_C2R_BATCH_SIZE:-256}" \
                FD_MIN_UV_DISTANCE_M="${FD_MIN_UV_DISTANCE_M:-}" \
                FD_RASTER_UV_THRESHOLD="${FD_RASTER_UV_THRESHOLD:-0.0}" \
                FD_DO_WGRIDDING="${FD_DO_WGRIDDING:-}" )
jid_fastducc=$(chain "$jid_fastducc" "fastducc")

if [[ -n "${_prev_slurm_partition}" ]]; then
  export SLURM_PARTITION="${_prev_slurm_partition}"
else
  unset SLURM_PARTITION
fi
if [[ -n "${_prev_sbatch_partition:-}" ]]; then
  export SBATCH_PARTITION="${_prev_sbatch_partition}"
fi
if [[ -n "${_prev_slurm_gres}" ]]; then
  export SLURM_GRES="${_prev_slurm_gres}"
else
  unset SLURM_GRES
fi

# aggregate per chunk
jid_agg=$( sbatch_submit "fastducc_aggregate_chunks" "${AGG_TIME}" "${AGG_CPUS}" "${AGG_MEM}" "${CHUNK_ARRAY_SPEC}" "${RUN_FASTDUCC_AGG}" "${jid_fastducc}" \
           SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" CHUNK_GLOB="${FD_CHUNK_GLOB}" MAX_N_CANDIDATES_PER_SOURCE="${MAX_N_CANDIDATES_PER_SOURCE}" )
jid_agg=$(chain "$jid_agg" "fastducc_aggregate_chunks")

# (optional) aggregate observation if wrapper provided
_run_extract_ds=0
if [[ "${FD_ENABLE_EXTRACT_DS:-0}" == "1" || "${FD_ENABLE_EXTRACT_DS:-0}" == "true" || "${FD_ENABLE_EXTRACT_DS:-0}" == "True" ]]; then
  _run_extract_ds=1
fi

if [[ -n "${RUN_FASTDUCC_OBSAGG:-}" ]]; then
  if (( _run_extract_ds == 1 )); then
    _obsagg_render_plots="0"
  else
    _obsagg_render_plots="${FD_RENDER_SUMMARY_PLOTS:-1}"
  fi
  jid_obs=$( sbatch_submit "fastducc_obsagg" "${AGG_TIME}" "${AGG_CPUS}" "${AGG_MEM}" "" "${RUN_FASTDUCC_OBSAGG}" "${jid_agg}" \
             SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" MAX_N_CANDIDATES_PER_SOURCE="${MAX_N_CANDIDATES_PER_SOURCE}" \
             FD_RENDER_SUMMARY_PLOTS="${_obsagg_render_plots}" \
             FD_SUMMARY_TOP_EVENTS_PER_SOURCE="${FD_SUMMARY_TOP_EVENTS_PER_SOURCE:-5}" )
  jid_obs=$(chain "$jid_obs" "fastducc_obsagg")
  jid_prev="$jid_obs"
else
  jid_prev="$jid_agg"
fi

if (( _run_extract_ds == 1 )); then
  # Dynamic spectrum extraction (boxcar only): fastducc beam-batched streaming (default) or legacy dstools
  for kind in "boxcar"; do
    KIND="$kind"
    if [[ "${DS_ENGINE:-fastducc}" == "dstools" ]]; then
      jid_prev=$( sbatch_submit "fastducc_extract_ds_${kind}" "${EXTRACT_TIME}" "${EXTRACT_CPUS}" "${EXTRACT_MEM}" "" "${RUN_DSTOOLS_EXTRACT_DS:-${SCRIPT_DIR}/scripts/slurm/run_dstools_extract_cands.sh}" "${jid_prev}" \
                  SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" KIND="${KIND}" DS_ENGINE="dstools" \
                  DS_N_WORKERS="${DS_N_WORKERS:-${DS_DASK_MAX_WORKERS:-48}}" DS_CPUS="${DS_CPUS:-1}" DS_MEM="${DS_MEM:-4GB}" \
                  DS_WALLTIME="${DS_WALLTIME:-01:00:00}" DS_MIN_SNR="${DS_MIN_SNR:-8.0}" \
                  DS_QUEUE="${DS_QUEUE:-${DS_SLURM_PARTITION:-}}" DS_PROJECT="${DS_PROJECT:-${DS_SLURM_ACCOUNT:-}}" \
                  DS_BATCH_SIZE="${DS_BATCH_SIZE:-200}" DS_RETRIES="${DS_RETRIES:-1}" DS_SLEEP_BETWEEN_BATCHES="${DS_SLEEP_BETWEEN_BATCHES:-0}" \
                  SCRIPT_DIR="${SCRIPT_DIR}" SCRIPT="${EXTRACT_SCRIPT:-${SCRIPT_DIR}/src/dstools/extract_ds_orchestrator.py}" \
                  DS_BEAM_SCOPE="${DS_BEAM_SCOPE:-union}" DS_MATCH_ARCSEC="${DS_MATCH_ARCSEC:-35.0}" \
                  DS_MS_GLOB_TEMPLATE="${DS_MS_GLOB_TEMPLATE:-**/cracoData*%s*uvsub.ms}" \
                  DS_DATACOLUMN="${DS_DATACOLUMN:-data}" DS_PRIMARY_BEAM="${DS_PRIMARY_BEAM:-}" DS_NOFLAG="${DS_NOFLAG:-false}" \
                  DS_BASELINE_AVERAGE="${DS_BASELINE_AVERAGE:-true}" DS_MINUVDIST="${DS_MINUVDIST:-${DS_MIN_UV_DISTANCE_M:-0.0}}" \
                  DS_UPDATE_SUMMARY_PLOTS="${DS_UPDATE_SUMMARY_PLOTS:-true}" \
                  DS_VERBOSE="${DS_VERBOSE:-false}" DS_OVERWRITE="${DS_OVERWRITE:-false}" DS_DRY_RUN="${DS_DRY_RUN:-false}" \
                  DS_CATALOGUE="${DS_CATALOGUE:-}" DS_SCAN_SCOPE="${DS_SCAN_SCOPE:-all}" DS_JOB_EXTRA="${DS_JOB_EXTRA:---tmp=150GB}" )
    else
      jid_prev=$( sbatch_submit "fastducc_extract_ds_${kind}" "${EXTRACT_TIME}" "${EXTRACT_CPUS}" "${EXTRACT_MEM}" "" "${RUN_EXTRACT_DS}" "${jid_prev}" \
                  SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" KIND="${KIND}" \
                  DS_PARALLEL_MODE="${DS_PARALLEL_MODE:-dask-slurm}" \
                  DS_DASK_MIN_WORKERS="${DS_DASK_MIN_WORKERS:-1}" DS_DASK_MAX_WORKERS="${DS_DASK_MAX_WORKERS:-${DS_N_WORKERS:-48}}" \
                  DS_SLURM_CORES="${DS_SLURM_CORES:-2}" DS_SLURM_MEM="${DS_SLURM_MEM:-6GB}" \
                  DS_SLURM_WALLTIME="${DS_SLURM_WALLTIME:-00:30:00}" \
                  DS_SLURM_PARTITION="${DS_SLURM_PARTITION:-${DS_QUEUE:-}}" DS_SLURM_ACCOUNT="${DS_SLURM_ACCOUNT:-${DS_PROJECT:?DS_SLURM_ACCOUNT must be set in CONFIG}}" \
                  DS_MAX_BATCH_CANDS="${DS_MAX_BATCH_CANDS:-10}" DS_CHUNK_ROWS="${DS_CHUNK_ROWS:-100000}" \
                  DS_POL="${DS_POL:-I}" DS_DATACOLUMN="${DS_DATACOLUMN:-DATA}" \
                  DS_MIN_SNR="${DS_MIN_SNR:-8.0}" DS_MIN_UV_DISTANCE_M="${DS_MIN_UV_DISTANCE_M:-${DS_MINUVDIST:-0.0}}" \
                  DS_MS_GLOB_TEMPLATE="${DS_MS_GLOB_TEMPLATE:-**/cracoData*%s*uvsub.ms}" \
                  DS_UPDATE_SUMMARY_PLOTS="${DS_UPDATE_SUMMARY_PLOTS:-true}" \
                  DS_VERBOSE="${DS_VERBOSE:-false}" DS_OVERWRITE="${DS_OVERWRITE:-false}" \
                  DS_DRY_RUN="${DS_DRY_RUN:-false}" DS_CATALOGUE="${DS_CATALOGUE:-}" )
    fi
    jid_prev=$(chain "$jid_prev" "fastducc_extract_ds_${kind}")
  done

  # Redo observation aggregation after ds extraction to populate candidate dynamic_spectra/ directories
  if [[ -n "${RUN_FASTDUCC_OBSAGG:-}" ]]; then
    jid_obs_final=$( sbatch_submit "fastducc_obsagg_final" "${AGG_TIME}" "${AGG_CPUS}" "${AGG_MEM}" "" "${RUN_FASTDUCC_OBSAGG}" "${jid_prev}" \
                     SBID="${SBID}" DATA_ROOT="${DATA_ROOT}" MAX_N_CANDIDATES_PER_SOURCE="${MAX_N_CANDIDATES_PER_SOURCE}" \
                     FD_RENDER_SUMMARY_PLOTS="${FD_RENDER_SUMMARY_PLOTS:-1}" \
                     FD_SUMMARY_TOP_EVENTS_PER_SOURCE="${FD_SUMMARY_TOP_EVENTS_PER_SOURCE:-5}" )
    jid_obs_final=$(chain "$jid_obs_final" "fastducc_obsagg_final")
    jid_prev="$jid_obs_final"
  fi
fi

echo "Pipeline submitted."
