#!/bin/bash
#SBATCH --job-name=fastducc_ms
#SBATCH --output=logs/fastducc_%A_%a.out
#SBATCH --error=logs/fastducc_%A_%a.err
#SBATCH --time=24:00:00
#SBATCH --cpus-per-task=1
#SBATCH --mem=32G
#SBATCH --array=0-35

set -euo pipefail

# environment variables
USE_CONTAINER=${USE_CONTAINER:-False}
: "${CRYSTALBALL_ENV:?CRYSTALBALL_ENV must be set via config.sh}"
CRYSTALBALL_SIF="${CRYSTALBALL_SIF:-${CONTAINER_DIR:+${CONTAINER_DIR}/casacore.sif}}"

SBID=${SBID:-SB77974}
: "${DATA_ROOT:?DATA_ROOT must be set via config.sh}"
EXTENSION=${EXTENSION:-"B0"}
# pattern relative to data-root/SBID; {beam:02d} will be replaced with the beam index
PATTERN=${PATTERN:-"*beam{beam:02d}*.cal${EXTENSION}.ms"}
FD_WORKER_TIME="${FD_WORKER_TIME:-${FD_TIME:-08:00:00}}"

OUT_PREFIX=${OUT_PREFIX:-"uvsub"}  # not used by fastducc; kept for compatibility/logging
INDEX=${INDEX:-1}
SELFCAL=${SELFCAL:-1}

# options for search/no search/plot_cands/only
FD_NO_VAR_SEARCH=${FD_NO_VAR_SEARCH:-${NO_VAR_SEARCH:-}}
FD_NO_BOX_SEARCH=${FD_NO_BOX_SEARCH:-${NO_BOX_SEARCH:-}}
FD_PLOT_CANDS_ONLY=${FD_PLOT_CANDS_ONLY:-${PLOT_CANDS_ONLY:-}}
FD_ENABLE_VAR_CHUNK=${FD_ENABLE_VAR_CHUNK:-1}
FD_ENABLE_VAR_SCAN=${FD_ENABLE_VAR_SCAN:-1}
FD_ENABLE_VAR_OBS=${FD_ENABLE_VAR_OBS:-1}

# Configuration options for fastducc
# If processing continuum visibilities, ensure full-array resolution, box size, and bounded chunk size/memory:
if [[ "${PATTERN}" == *"continuum"* ]]; then
  [[ -z "${FD_NPIX_X:-}" || "${FD_NPIX_X}" == "384" ]] && FD_NPIX_X=1920
  [[ -z "${FD_NPIX_Y:-}" || "${FD_NPIX_Y}" == "384" ]] && FD_NPIX_Y=1920
  [[ -z "${FD_PIXSIZE_ARCSEC:-}" || "${FD_PIXSIZE_ARCSEC}" == "22.0" ]] && FD_PIXSIZE_ARCSEC=4.4
  [[ -z "${FD_LOCAL_BOX_SIZE:-}" || "${FD_LOCAL_BOX_SIZE}" == "64" ]] && FD_LOCAL_BOX_SIZE=128
  [[ -z "${FD_CHUNK_SIZE:-}" || "${FD_CHUNK_SIZE}" -gt 256 ]] && FD_CHUNK_SIZE=256
  [[ -z "${FD_SLURM_MEM:-}" || "${FD_SLURM_MEM}" == "32GB" || "${FD_SLURM_MEM}" == "24GB" || "${FD_SLURM_MEM}" == "22GB" ]] && FD_SLURM_MEM="64GB"
  [[ -z "${FD_GPU_C2R_BATCH_SIZE:-}" || "${FD_GPU_C2R_BATCH_SIZE}" -gt 16 ]] && FD_GPU_C2R_BATCH_SIZE=16
fi

FD_CHUNK_SIZE="${FD_CHUNK_SIZE:-512}"
FD_CORR_MODE="${FD_CORR_MODE:-single}"
FD_BASIS="${FD_BASIS:-linear}"
FD_SINGLE_POL="${FD_SINGLE_POL:-XX}"
FD_CANDIDATES_DIR="${FD_CANDIDATES_DIR:-}"
FD_CONTINUUM_DIR="${FD_CONTINUUM_DIR:-}"
FD_DETECT_NEGATIVE="${FD_DETECT_NEGATIVE:-}"
FD_NPIX_X="${FD_NPIX_X:-384}"
FD_NPIX_Y="${FD_NPIX_Y:-384}"
FD_PIXSIZE_ARCSEC="${FD_PIXSIZE_ARCSEC:-22.0}"
FD_THRESHOLD_SIGMA="${FD_THRESHOLD_SIGMA:-8.0}"
FD_BOXCAR_WIDTHS="${FD_BOXCAR_WIDTHS:-1 2 4 8 12 16 24 32 48 64 96 128}"
FD_VAR_THRESHOLD_SIGMA="${FD_VAR_THRESHOLD_SIGMA:-8.0}"
FD_ENABLE_LOCAL_STATS="${FD_ENABLE_LOCAL_STATS:-1}"
FD_LOCAL_BOX_SIZE="${FD_LOCAL_BOX_SIZE:-64}"
FD_PARALLEL_MODE="${FD_PARALLEL_MODE:-dask-slurm}"
FD_DASK_WORKERS="${FD_DASK_WORKERS:-0}"
FD_SLURM_CORES_PER_WORKER="${FD_SLURM_CORES_PER_WORKER:-1}"
FD_SLURM_MEM="${FD_SLURM_MEM:-22GB}"

# Dedispersion & chunk filtering options
FD_DM="${FD_DM:-}"
FD_DM_LIST="${FD_DM_LIST:-}"
FD_DM_MIN="${FD_DM_MIN:-0.0}"
FD_DM_MAX="${FD_DM_MAX:-1000.0}"
FD_DM_STEP="${FD_DM_STEP:-}"
FD_DM_TOL="${FD_DM_TOL:-1.25}"
FD_DEDISP_MODE="${FD_DEDISP_MODE:-fullband}"
FD_SCAN_ID="${FD_SCAN_ID:-}"
FD_MAX_CHUNKS="${FD_MAX_CHUNKS:-}"
FD_COLLAPSE_CHANNELS="${FD_COLLAPSE_CHANNELS:-}"
FD_NSUBBANDS="${FD_NSUBBANDS:-16}"
FD_EXACT_UVW="${FD_EXACT_UVW:-}"

# GPU / Direct half-plane rasterisation & C2R imaging options
FD_DEVICE="${FD_DEVICE:-cpu}"
FD_ENGINE="${FD_ENGINE:-wgridder}"
FD_RASTER_MODE="${FD_RASTER_MODE:-wgridder}"
FD_PAD_RADIUS="${FD_PAD_RADIUS:-6}"
FD_GPU_C2R_BATCH_SIZE="${FD_GPU_C2R_BATCH_SIZE:-256}"
FD_MIN_UV_DISTANCE_M="${FD_MIN_UV_DISTANCE_M:-}"
FD_RASTER_UV_THRESHOLD="${FD_RASTER_UV_THRESHOLD:-0.0}"
FD_DO_WGRIDDING="${FD_DO_WGRIDDING:-1}"
FD_PRODUCT_FORMAT="${FD_PRODUCT_FORMAT:-hdf5}"
FD_DEFER_SUMMARY_PLOTS="${FD_DEFER_SUMMARY_PLOTS:-1}"
FD_RESUME="${FD_RESUME:-0}"
FD_FINALIZE_ONLY="${FD_FINALIZE_ONLY:-0}"
FD_KEEP_CHECKPOINTS="${FD_KEEP_CHECKPOINTS:-0}"

if [[ "${FD_DEVICE}" == "cuda" ]]; then
  FD_PARALLEL_MODE="serial"
  [[ "${FD_ENGINE}" == "wgridder" ]] && FD_ENGINE="direct_raster"
fi

beam="${SLURM_ARRAY_TASK_ID}"
printf -v beam2 "%02d" "${beam}"
root="${DATA_ROOT}/${SBID}"
glob="${PATTERN//\{beam:02d\}/${beam2}}"

if (( SELFCAL == 1 )); then
  if (( INDEX > 0 )); then
    glob2="${glob/calB0/selfcal_${INDEX}}"
    glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}" # catch all for continuum
  else
    glob2="${glob}"
  fi
else
  if (( INDEX > 0 )); then
    glob2="${glob/calB0/calG${INDEX}}"
    glob2="${glob2/_averaged_cal.leakage/.selfcal_${INDEX}}" # catch all for continuum
  else
    glob2="${glob}"
  fi
fi

search_glob="${root}/${glob2}"

# Expand glob to array
shopt -s nullglob
msnames=( ${search_glob} )
shopt -u nullglob

if [[ ${#msnames[@]} -eq 0 ]]; then
  echo "WARN: No MS found for SBID=${SBID} beam=${beam2} using '${search_glob}'"
  exit 0
fi

echo "Discovered ${#msnames[@]} MS file(s) for SBID=${SBID}, beam=${beam2}:"
for ms in "${msnames[@]}"; do
  echo "  - ${ms}"
done

if [[ "${USE_CONTAINER}" == "True" && -n "${CRYSTALBALL_SIF}" ]]; then
    # container mode
    FASTDUCC=${CRYSTALBALL:-apptainer exec --bind ${BIND_SRC}:${BIND_SRC} ${CRYSTALBALL_SIF} fastducc}
else
    # venv mode
    if [[ "${FD_DEVICE}" == "cuda" || "${FD_DEVICE}" == "auto" ]]; then
      if [[ -n "${LOTRUN_CUDA_MODULE:-}" || -n "${LOTRUN_CMAKE_MODULE:-}" ]]; then
        module load ${LOTRUN_CUDA_MODULE:-} ${LOTRUN_CMAKE_MODULE:-} 2>/dev/null || true
      fi
      if [[ -n "${CUDA_HOME:-${LOTRUN_CUDA_HOME:-}}" ]]; then
        export CUDA_HOME="${CUDA_HOME:-${LOTRUN_CUDA_HOME}}"
        export CUDA_PATH="${CUDA_PATH:-${CUDA_HOME}}"
      fi
      : "${CUPY_CACHE_DIR:?CUPY_CACHE_DIR must be set via config.sh}"
      export CUPY_CACHE_DIR
      mkdir -p "${CUPY_CACHE_DIR}"
      nvidia-smi || true
    elif [[ -n "${LOTRUN_PYTHON_MODULE:-}" ]]; then
      module load "${LOTRUN_PYTHON_MODULE}" 2>/dev/null || true
    fi
    unset PYTHONPATH
    if [[ ! -x "${CRYSTALBALL_ENV}/bin/python3" && -x "${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}/bin/python3" ]]; then
      CRYSTALBALL_ENV="${CRYSTALBALL_ENV_PETRICHOR:-${CRYSTALBALL_ENV%/}_petrichor}"
    fi
    source "${CRYSTALBALL_ENV}/bin/activate"
    FASTDUCC=${CRYSTALBALL:-fastducc}
fi

# Compute nodes may use an ASCII locale, which breaks CuPy kernel compilation
export PYTHONUTF8=1
export OMP_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"
export MKL_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"
export OPENBLAS_NUM_THREADS="${SLURM_CPUS_PER_TASK:-1}"

# ---------------------- Run fastducc on each MS ----------------------------
for ms in "${msnames[@]}"; do
  echo "Running fastducc on: ${ms}"
  
  cmd=( ${FASTDUCC} --msname "${ms}"
    --chunk-size "${FD_CHUNK_SIZE}"
    --corr-mode "${FD_CORR_MODE}"
    --basis "${FD_BASIS}"
    --single-pol "${FD_SINGLE_POL}"
    --npix-x "${FD_NPIX_X}"
    --npix-y "${FD_NPIX_Y}"
    --pixsize-arcsec "${FD_PIXSIZE_ARCSEC}"
    --threshold-sigma "${FD_THRESHOLD_SIGMA}"
    --boxcar-widths ${FD_BOXCAR_WIDTHS}
    --var-threshold-sigma "${FD_VAR_THRESHOLD_SIGMA}"
    --parallel-mode "${FD_PARALLEL_MODE}"
    --dask-workers "${FD_DASK_WORKERS}"
    --slurm-cores-per-worker "${FD_SLURM_CORES_PER_WORKER}"
    --slurm-mem "${FD_SLURM_MEM}"
    --slurm-walltime "${FD_WORKER_TIME}"
    --continuum-dir "${FD_CONTINUUM_DIR:-${root}/continuum_images/}"
  )

  if [[ -n "${FD_CANDIDATES_DIR}" ]]; then
    cmd+=( --candidates-dir "${FD_CANDIDATES_DIR}" )
  fi
  if [[ "${FD_DETECT_NEGATIVE}" == "1" || "${FD_DETECT_NEGATIVE}" == "true" || "${FD_DETECT_NEGATIVE}" == "True" ]]; then
    cmd+=( --detect-negative )
  elif [[ "${FD_DETECT_NEGATIVE}" == "0" || "${FD_DETECT_NEGATIVE}" == "false" || "${FD_DETECT_NEGATIVE}" == "False" ]]; then
    cmd+=( --no-detect-negative )
  fi

  if [[ -n "${FD_NO_VAR_SEARCH}" ]]; then
    cmd+=( --no-var-search )
  fi
  if [[ -n "${FD_NO_BOX_SEARCH}" ]]; then
    cmd+=( --no-boxcar-search )
  fi
  if [[ -n "${FD_PLOT_CANDS_ONLY}" ]]; then
    cmd+=( --plot-cands-only )
  fi
  if [[ "${FD_ENABLE_VAR_CHUNK}" == "1" || "${FD_ENABLE_VAR_CHUNK}" == "true" || "${FD_ENABLE_VAR_CHUNK}" == "True" ]]; then
    cmd+=( --enable-var-chunk )
  else
    cmd+=( --disable-var-chunk )
  fi
  if [[ "${FD_ENABLE_VAR_SCAN}" == "1" || "${FD_ENABLE_VAR_SCAN}" == "true" || "${FD_ENABLE_VAR_SCAN}" == "True" ]]; then
    cmd+=( --enable-var-scan )
  else
    cmd+=( --disable-var-scan )
  fi
  if [[ "${FD_ENABLE_VAR_OBS}" == "1" || "${FD_ENABLE_VAR_OBS}" == "true" || "${FD_ENABLE_VAR_OBS}" == "True" ]]; then
    cmd+=( --enable-var-obs )
  else
    cmd+=( --disable-var-obs )
  fi
  if [[ "${FD_ENABLE_LOCAL_STATS}" == "1" || "${FD_ENABLE_LOCAL_STATS}" == "true" || "${FD_ENABLE_LOCAL_STATS}" == "True" ]]; then
    cmd+=( --enable-local-stats --local-box-size "${FD_LOCAL_BOX_SIZE}" )
  else
    cmd+=( --disable-local-stats )
  fi

  # Forward DM & chunk filtering arguments
  if [[ -n "${FD_DM}" ]]; then
    cmd+=( --dm "${FD_DM}" )
  fi
  if [[ -n "${FD_DM_LIST}" ]]; then
    cmd+=( --dm-list ${FD_DM_LIST} )
  fi
  if [[ -n "${FD_DM_MIN}" ]]; then
    cmd+=( --dm-min "${FD_DM_MIN}" )
  fi
  if [[ -n "${FD_DM_MAX}" ]]; then
    cmd+=( --dm-max "${FD_DM_MAX}" )
  fi
  if [[ -n "${FD_DM_STEP}" ]]; then
    cmd+=( --dm-step "${FD_DM_STEP}" )
  fi
  if [[ -n "${FD_DM_TOL}" ]]; then
    cmd+=( --dm-tol "${FD_DM_TOL}" )
  fi
  if [[ -n "${FD_SCAN_ID}" ]]; then
    cmd+=( --scan-id "${FD_SCAN_ID}" )
  fi
  if [[ -n "${FD_MAX_CHUNKS}" && "${FD_MAX_CHUNKS}" != "0" ]]; then
    cmd+=( --max-chunks "${FD_MAX_CHUNKS}" )
  fi
  if [[ "${FD_COLLAPSE_CHANNELS}" == "1" || "${FD_COLLAPSE_CHANNELS}" == "true" || "${FD_COLLAPSE_CHANNELS}" == "True" ]]; then
    cmd+=( --collapse-channels )
  elif [[ -n "${FD_COLLAPSE_CHANNELS}" ]]; then
    cmd+=( --no-collapse-channels )
  fi
  if [[ -n "${FD_NSUBBANDS}" ]]; then
    cmd+=( --nsubbands "${FD_NSUBBANDS}" )
  fi
  if [[ -n "${FD_DEDISP_MODE}" ]]; then
    cmd+=( --dedisp-mode "${FD_DEDISP_MODE}" )
  fi
  if [[ "${FD_EXACT_UVW}" == "0" || "${FD_EXACT_UVW}" == "false" || "${FD_EXACT_UVW}" == "False" ]]; then
    cmd+=( --no-exact-uvw )
  elif [[ -n "${FD_EXACT_UVW}" ]]; then
    cmd+=( --exact-uvw )
  fi

  # Forward GPU / direct half-plane rasterisation & C2R imaging arguments
  cmd+=( --engine "${FD_ENGINE}" --device "${FD_DEVICE}" --raster-mode "${FD_RASTER_MODE}" --product-format "${FD_PRODUCT_FORMAT}" )
  if [[ "${FD_DEFER_SUMMARY_PLOTS}" == "1" || "${FD_DEFER_SUMMARY_PLOTS}" == "true" || "${FD_DEFER_SUMMARY_PLOTS}" == "True" ]]; then
    cmd+=( --defer-summary-plots )
  fi
  if [[ -n "${FD_PAD_RADIUS}" ]]; then
    cmd+=( --pad-radius "${FD_PAD_RADIUS}" )
  fi
  if [[ -n "${FD_GPU_C2R_BATCH_SIZE}" ]]; then
    cmd+=( --gpu-c2r-batch-size "${FD_GPU_C2R_BATCH_SIZE}" )
  fi
  if [[ -n "${FD_MIN_UV_DISTANCE_M}" ]]; then
    cmd+=( --min-uv-distance-m "${FD_MIN_UV_DISTANCE_M}" )
  fi
  if [[ -n "${FD_RASTER_UV_THRESHOLD}" ]]; then
    cmd+=( --raster-uv-threshold "${FD_RASTER_UV_THRESHOLD}" )
  fi
  if [[ "${FD_DO_WGRIDDING}" == "1" || "${FD_DO_WGRIDDING}" == "true" || "${FD_DO_WGRIDDING}" == "True" ]]; then
    cmd+=( --do-wgridding )
  elif [[ "${FD_DO_WGRIDDING}" == "0" || "${FD_DO_WGRIDDING}" == "false" || "${FD_DO_WGRIDDING}" == "False" ]]; then
    cmd+=( --no-wgridding )
  fi
  if [[ "${FD_RESUME}" == "1" || "${FD_RESUME}" == "true" || "${FD_RESUME}" == "True" ]]; then
    cmd+=( --resume )
  fi
  if [[ "${FD_FINALIZE_ONLY}" == "1" || "${FD_FINALIZE_ONLY}" == "true" || "${FD_FINALIZE_ONLY}" == "True" ]]; then
    cmd+=( --finalize-only )
  fi
  if [[ "${FD_KEEP_CHECKPOINTS}" == "1" || "${FD_KEEP_CHECKPOINTS}" == "true" || "${FD_KEEP_CHECKPOINTS}" == "True" ]]; then
    cmd+=( --keep-checkpoints )
  fi
  if [[ "${FD_PARALLEL_MODE}" == "serial" && -n "${SLURM_CPUS_PER_TASK:-}" ]]; then
    cmd+=( --nthreads "${SLURM_CPUS_PER_TASK}" )
  fi

  echo "Running command: ${cmd[*]}"
  "${cmd[@]}"
done

#   fastducc --msname "${ms}" \
#   --chunk-size 512 \
#   --corr-mode single \
#   --basis linear \
#   --single-pol XX \
#   --npix-x 384 \
#   --npix-y 384 \
#   --pixsize-arcsec 22.0 \
#   --threshold-sigma 8.0 \
#   --boxcar-widths 1 2 4 8 12 16 24 32 48 64 96 128 \
#   --var-threshold-sigma 8.0 \
#   --parallel-mode dask-slurm \
#   --dask-workers 16 \
#   --slurm-cores-per-worker 1 \
#   --slurm-mem 32GB \
#   --slurm-walltime 00:45:00 \
#   --continuum-dir "${root}/continuum_images/"
  
# done

