# `lotrun_processing`

ASKAP / CRACO high-time-resolution and 10-second continuum visibility processing pipeline orchestrated on Slurm.

Handles end-to-end calibration, self-calibration, continuum imaging, visibility subtraction (`uvsub`), and `fastducc` transient-search hand-off across all 36 ASKAP beams.

## Pipeline Overview

1. **Data staging & preparation**: downloads or symlinks UVFITS/MS data, imports into Measurement Sets, applies initial flagging (`aoflagger/ASKAP.lua`, outer-channel flagging, quacking).
2. **Bandpass & continuum calibration**: derives/applies bandpass solutions, retro-applies RACS-derived calibration tables where configured (`src/casa/adapt_continuum_caltables.py`, `src/casa/retro_racs_cal.py`), and concatenates scan chunks.
3. **Self-calibration & sky modelling**: runs WSClean imaging and prediction (`scripts/slurm/run_wsclean_*.sh`), Crystalball / Numba DFT sky-model prediction (`src/skymodel/skymodel_predict.py`), and phase/amplitude self-calibration (`src/casa/selfcal_ms_beams.py`).
4. **Visibility subtraction (`uvsub`)**: subtracts the continuum sky model across beams (`src/casa/uvsub_ms_beams.py`) to produce `*.uvsub.ms` datasets consumed by `fastducc` and `lotrun_periodicity`.
5. **Transient search & dynamic-spectrum extraction**: dispatches `fastducc` transient searches (`scripts/slurm/run_fastducc_beams.sh`), aggregates candidates across chunks and observations, and extracts candidate dynamic spectra via the canonical orchestrator (`src/dstools/extract_ds_orchestrator.py`).

## Directory Structure

```text
lotrun_processing/
|-- aoflagger/          # ASKAP AOFlagger Lua strategy
|-- configs/            # Pipeline configuration files (config.sh, config_10s.sh)
|-- pipelines/          # Slurm pipeline drivers and helpers (pipeline.sh, pipeline_10s.sh, slurm_helpers.sh)
|-- scripts/
|   |-- slurm/          # Per-stage Slurm batch wrappers
|   `-- utils/          # Download, symlink, and MS metadata utilities
|-- src/
|   |-- casa/           # CASA/casacore beam calibration, flagging, uvsub, and plotting helpers
|   |-- dstools/        # Canonical dynamic-spectrum extraction orchestrator
|   `-- skymodel/       # Sky-model DFT prediction (CPU/Numba)
`-- tests/              # Unit and regression tests
```

## Quick Start

### 1. Dry-Run Slurm Submission
```bash
./pipelines/pipeline.sh SBID=SBXXXXXX CONFIG=configs/config.sh DRY_RUN=1
```

### 2. Submit Full Pipeline
```bash
# High-time-resolution CRACO processing:
./pipelines/pipeline.sh SBID=SBXXXXXX CONFIG=configs/config.sh

# 10-second continuum processing:
./pipelines/pipeline_10s.sh SBID=SBXXXXXX
```

### 3. Run Unit Tests (Login Node, Single Core)
```bash
OPENBLAS_NUM_THREADS=1 OMP_NUM_THREADS=1 \
  PYTHONPATH=src:src/casa:src/skymodel:/path/to/fastducc \
  python3 -m pytest -q tests/
```

## Relationship to Sibling Repositories

- **`fastducc`** is the core computation engine (imaging, dedispersion, transient search, GPU kernels, candidate storage/plotting).
- **`lotrun_processing`** orchestrates calibration, imaging, `uvsub`, transient search, and dynamic-spectrum extraction on Slurm.
- **`lotrun_periodicity`** orchestrates whole-observation periodicity searches (UV-FFA, 3D/ragged NUFFT, and `pdmp` refinement) on the `*.uvsub.ms` products generated here.
