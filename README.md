# VortexStream: Real-Time Video QoE Analytics Pipeline

A streaming analytics pipeline for video-streaming (OTT) Quality of Experience. It replays real player telemetry from the Stanford Puffer dataset through Kafka, computes session-level and regional QoE metrics with Spark Structured Streaming, raises alerts on degradations, keeps hot state in HBase and history in a DuckDB/Parquet warehouse, and predicts session abandonment.

> **Reproducibility warning.** The `src/qoe/data/` package is **not in the repository**: the `.gitignore` rule `data/` also matches `src/qoe/data/`. It contains the Puffer download, profiling, preprocessing, simulated-dimension and reference-data modules. The Makefile targets `data`, `data-fake`, `profile`, `preprocess` and `sim-data`, and the tests for phases 2, 3 and 14, depend on it. **A fresh clone cannot run the full pipeline until the package is restored.**
---

## Problem

Streaming platforms lose viewers to rebuffering, slow start-up and playback failures. Operators need to detect regional or CDN-level degradation within minutes, explain it, and anticipate which sessions are likely to be abandoned.

## Data

- **Real:** one 24-hour slice of Stanford Puffer client telemetry (buffer, video sent and video acked logs)
- **Simulated, clearly labelled:** Puffer has no commercial dimensions, so `city`, `isp`, `cdn`, `device`, `app_version`, packet loss, synthetic users and content, and injected faults (throttling, CDN 5xx errors, decoder crashes) are generated deterministically. See `docs/simulated_fields.md`.

## Pipeline

| Stage | Module | Description |
|---|---|---|
| Replay and chaos | `qoe.producers` | Replays events to Kafka at configurable speed with fault injection and chaos (duplicates, late or malformed events) |
| Q0: ingest and clean | `streaming/q0_ingest_clean.py` | Parse, validate, standardise, deduplicate, enrich |
| Q1: session tracker | `streaming/q1_session_tracker.py` | Stateful session lifecycle, stalls, video start failures, idle timeouts |
| Q2 and Q3: aggregation | `q2_qoe_aggregator.py`, `q3_network_aggregator.py` | Windowed QoE score and network metrics across several time grains |
| Q4: ML scoring | `q4_ml_scoring.py` | Scores live sessions with the abandonment model |
| Alerting | `streaming/alerting.py` | Rules R1–R4 (rebuffering, QoE drop, start failures, errors) with hysteresis and cooldown |
| Hot store | `sinks_hbase.py` | HBase tables with 16-bucket salted, reverse-time row keys |
| Warehouse | `sinks_warehouse.py`, `qoe.batch` | Parquet layers (silver, `gold_qoe_5m`, alerts, predictions) queried with DuckDB; Spark RDD and SQL batch jobs |
| ML | `qoe.ml` | Abandonment classifier (scikit-learn Random Forest / Gradient Boosting), anomaly detection, forecasting |
| Verification | `qoe.verify` | Reconciliation checks V1–V8, lineage, alert and anomaly evaluation |
| Dashboard | `qoe.dashboard` | Streamlit operations UI |

## Architecture

```mermaid
flowchart LR
    P[Stanford Puffer telemetry<br/>+ simulated dimensions] --> R[Replay producer<br/>faults · chaos]
    R --> K[Kafka KRaft topics]
    K --> S0[Q0 clean & enrich]
    S0 --> S1[Q1 session tracker]
    S0 --> S23[Q2/Q3 windowed aggregates]
    S1 --> S4[Q4 ML scoring]
    S23 --> AL[Alerting R1–R4]
    S1 & S23 & AL & S4 --> HB[(HBase hot store)]
    S0 & S23 & AL & S4 --> WH[(Parquet + DuckDB warehouse)]
    HB --> D[Streamlit dashboard]
    WH --> D
```

## Tech stack

| Area | Technology |
|---|---|
| Streaming | Apache Kafka 3.8 (KRaft), Spark Structured Streaming (PySpark 3.5) |
| Storage | Apache HBase (happybase / Thrift), Parquet, DuckDB |
| ML | scikit-learn |
| UI | Streamlit, Kafka UI |
| Infrastructure | Docker Compose, Makefile |
| Language and tests | Python 3.11+, pytest, JSON Schema |

## Project structure

```
VortexStream/
├── src/qoe/
│   ├── producers/   # replay, faults, chaos
│   ├── streaming/   # Q0–Q4 jobs, alerting, sinks
│   ├── batch/       # RDD/SQL demos, rollups, warehouse
│   ├── ml/          # abandonment model, anomaly, forecast
│   ├── verify/      # reconciliation, lineage, evaluations
│   ├── dashboard/   # Streamlit app
│   └── common/      # config, schemas, HBase keys, Kafka utils
├── config/          # pipeline, chaos, faults, simulated dimensions
├── schemas/         # JSON schemas for events
├── sql/             # warehouse and report queries
├── docker/, docker-compose.yml, Makefile
├── docs/            # architecture, HBase design, ML report, performance, final report
└── tests/           # phase_0 … phase_14
```

## Getting started

Prerequisites: Docker with Compose v2 (8 GB+ RAM recommended) and Python 3.11+.

```bash
make doctor   # check the environment
make build    # build the app and HBase images
make up       # start Kafka, HBase, app and Kafka UI
make init     # create Kafka topics and HBase tables
make demo     # end-to-end demo
```

| Interface | URL |
|---|---|
| Streamlit dashboard | http://localhost:8501 |
| HBase Master UI | http://localhost:16010 |
| Kafka UI | http://localhost:8081 |

### Environment variables (`.env`, see `.env.example`)

Configuration overrides use the form `QOE__<section>__<key>`, e.g. `QOE__replay__speed=10`, `QOE__kafka__bootstrap_external=localhost:9092`, `QOE__hbase__host=localhost`, `QOE__hbase__port=9090`. Optional: `RUN_ID`, `LOG_LEVEL`.

Kafka, HBase Thrift and Kafka UI are exposed **without authentication** and are meant for local development only.

## Testing

```bash
make test-all        # or: make test-phase0 … make test-phase14
```

The suite has 81 test functions across phases 0–14. **They were not run during this review.** The phase 2, 3 and 14 tests import the missing `qoe.data` package and will fail on a fresh clone until it is restored.

## Reported results (from the project's own documentation, not independently reproduced)

- Abandonment model: AUC-ROC 0.884, AUC-PR 0.821 (`docs/ml_report.md`)
- Throughput of about 850 events/s sustained; end-to-end latency p50 3.8 s and p95 8.4 s from event to HBase (`docs/performance.md`)

## Team and AI assistance

VortexStream is a **team project**. The implementation was produced with substantial **AI assistance from the Antigravity coding agent**: all 21 commits in this repository (21–22 Oct 2026) are attributed to "Antigravity Agent <agent@antigravity.local>", so the Git history does not show individual team members' contributions.

## Limitations and future work

- Restore the missing `src/qoe/data/` package (anchor the ignore rule as `/data/`) so the pipeline and tests run from a clean clone.
- Reproduce the reported metrics and link them to CI runs; replace the static test badge.
- Commercial dimensions are simulated; only one day of Puffer data is used.
- Local-only security: no authentication or TLS on Kafka, HBase or the UIs; the Kafka UI image is pinned to `:latest`.

## License

No license has been chosen yet, so all rights are reserved by default. Stanford Puffer data is subject to its own terms.
