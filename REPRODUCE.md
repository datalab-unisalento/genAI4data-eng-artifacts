# Reproduce

This document describes how to reproduce the reported benchmark artifacts and paper results from this repository.

## Repository snapshot

For paper submissions, use the tagged release/archive rather than a moving branch. Zenodo DOI: https://doi.org/10.5281/zenodo.24693165 (record title: `eab-data-engineering`).

## Environment

- **Python:** 3.11+
- **Containers:** Docker + Docker Compose
- **Local LLM runtime:** Ollama
- **GPU:** NVIDIA GPU with enough memory for the evaluated 30B-class models (the reported runs used local Ollama-served models; see run records for model digests/runtime metadata)
- **OS:** Linux recommended (the harness was developed/tested on Linux)

Images are pinned by digest in Docker configuration where applicable. Run records contain model/runtime metadata for the reported experiments.

## 1) Smoke test (no full GPU experiment)

Install and run unit tests:

```sh
python3 -m pip install -e .
python3 -m unittest discover -s tests
```

Regenerate aggregate reports from the included run records:

```sh
python3 -m pip install numpy pandas scipy statsmodels matplotlib openpyxl
python3 scripts/make_report.py
```

Expected outputs are written under `benchmark-results/report/` (e.g., `stats.md`, `stats.json`, `tables_main.md`, `master_runs.csv`, extras).

## 2) Reproduce paper tables/statistics from included run records

The following files are derived from committed run records:

| Paper claim / artifact | Source in repo | How to regenerate/check |
|---|---|---|
| Overall pass rate (94/108, 87%, 95% Wilson CI [0.79, 0.92]), first attempt 88/108 (81%) | `benchmark-results/report/stats.md`, `benchmark-results/report/extras/repair_gain.md` | `python3 scripts/make_report.py`; inspect `stats.md` and `extras/repair_gain.md` |
| Per-platform pass rates (Airflow/Prefect/Kestra 18/18, NiFi 8/18, Dagster 17/18, n8n 15/18) | `benchmark-results/report/stats.md` | Same command; see “Pass rate per platform” table |
| Cochran’s Q / Holm-adjusted McNemar | `benchmark-results/report/stats.md` | Same command; see paired tests section |
| Repair gain by model/platform | `benchmark-results/report/extras/repair_gain.md` | Same command or `python3 scripts/paper_extras.py` as used by report pipeline |
| Paired platform effects vs NiFi | `benchmark-results/report/extras/paired_effects.md` | Same command |
| Failure counts by platform | `benchmark-results/report/extras/failures_by_platform.csv` | Same command |
| Dev/held-out split, kappa, rescore changes | `benchmark-results/report/extras/dev_heldout.md`, `kappa.md`, `rescore_changes.csv` | Same command |
| Main per-cell table | `benchmark-results/report/tables_main.md` | Same command |
| Raw per-cell run records | `benchmark-results/runs/` | Direct inspection; do not overwrite when reproducing reports |

## 3) Run reference/control checks

Reference artifacts validate the harness/platform/task cells:

```sh
bash scripts/run_experiments.sh
```

Or run controls/matrix scripts individually as documented in `scripts/` and `docs/experiment-protocol.md`. Full runs require Docker, Ollama, and a compatible NVIDIA GPU and can take substantial time.

## 4) Full experiment protocol

The full protocol is documented in `docs/experiment-protocol.md`. High-level entry point:

```sh
bash scripts/run_experiments.sh
```

This writes new run records under `benchmark-results/runs/`. For paper reproduction, regenerate reports from the committed snapshot before launching new runs.

## Datasets/fixtures

- Archived source inputs: `fixtures/sources/`
- Expected outputs: `fixtures/expected/`
- Task/spec manifest: `fixtures/benchmark.json`
- Capture/checksum metadata: `fixtures/capture.json`, `fixtures/manifest.json`

Live APIs are not called during benchmark execution; fixtures are archived local inputs.

## Numeric consistency check (submission snapshot)

The committed report files were checked against the PVLDB draft claims:

- Overall: 94/108 passed (87%), 95% Wilson CI [0.79, 0.92]; first-attempt 88/108 (81%); repair gain +6.
- Platforms: Airflow 18/18 (100%), Prefect 18/18 (100%), Kestra 18/18 (100%), Dagster 17/18 (94%), n8n 15/18 (83%), NiFi 8/18 (44%).
- Model repair gain: qwen3-coder:30b +1, nemotron-3.5-lightning:30b +3, cogito:32b +2.
- Cochran’s Q: Q=36.25, df=5, p=8.465e-07; Holm-adjusted McNemar shows significant NiFi differences vs Airflow/Dagster/Prefect/Kestra.

If these values change after regenerating from the same snapshot, investigate scorer/prompt/version drift before submission.
