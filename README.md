# Carbon-Aware Computing

A Python data pipeline that uses Great Britain's electricity carbon-intensity data to explore when flexible computing jobs could run with lower estimated emissions.

The project collects historical electricity data and forecasts, stores them in DuckDB, and compares three workload-scheduling strategies.

It uses real electricity data and synthetic computing jobs. No actual computing workloads are dispatched.

**Tech stack:** Python, Pandas, DuckDB, SQL, Parquet, Plotly, Docker Compose, pytest.

## Results

The historical demonstration uses electricity forecasts captured on October 26, 2026, and 12 simulated computing jobs sharing two workers.

Three scheduling strategies were compared:

- **Earliest feasible:** Runs jobs as early as possible.
- **Carbon-aware:** Looks for lower-emission periods using available electricity forecasts.
- **Capacity greedy:** Prioritizes jobs with less scheduling flexibility while considering forecast emissions.

All 12 simulated jobs completed within their deadlines under each strategy.

| Strategy | Forecast emissions (gCO₂) | Later historical estimate (gCO₂) |
|---|---:|---:|
| Earliest feasible | 990.58 | 1,121.78 |
| Carbon-aware | 893.28 | 1,331.18 |
| Capacity greedy | 896.88 | 1,341.38 |

The carbon-aware strategy initially predicted **9.8% lower emissions** than the earliest-feasible baseline.

However, using later historical electricity estimates, the same strategy produced **18.7% higher estimated emissions**.

The forecast had a mean absolute error of 29.23 gCO₂/kWh across 95 evaluated intervals.

This is an important limitation of forecast-based scheduling: choosing the lowest predicted carbon-intensity window does not guarantee a better outcome.

These results describe one simulated scenario, not measured emissions reductions or general scheduling performance.

## How it works

```text
Great Britain Carbon Intensity API
                |
          Python ingestion
                |
     Raw JSON + checksums
                |
        Validated Parquet
                |
           DuckDB + SQL
                |
       Workload scheduling
                |
     Historical evaluation
                |
         Plotly HTML report
```

### Data ingestion

The pipeline retrieves historical electricity carbon-intensity estimates, generation-mix data, and forecasts from the public API.

Responses are archived with timestamps and checksums. Validated records are stored in Parquet and loaded into DuckDB.

Incremental ingestion revisits recent intervals to capture updates. Repeated processing avoids duplicating previously stored records.

Saved API responses can also be replayed without making new requests.

### DuckDB and SQL

DuckDB stores the historical data, captured forecasts, simulated jobs, scheduling decisions, and evaluation results.

The main tables include:

| Table | Purpose |
|---|---|
| `snapshots` | Archived API responses and capture timestamps |
| `intensity_versions` | Historical intensity estimates and forecast versions |
| `generation_versions` | Electricity generation mix |
| `decisions` | Individual scheduling scenarios |
| `job_requests` | Simulated workloads and their constraints |
| `schedules` | Job allocations and estimated emissions |
| `evaluations` | Later historical evaluation of scheduling decisions |
| `pipeline_runs` | Pipeline execution history |

SQL queries use joins, aggregations, CTEs, and window functions to analyze forecasts, scheduling performance, and historical outcomes.

Example queries are available in `sql/analyses.sql`.

### Scheduling

Each simulated job has an earliest start time, deadline, duration, and assumed electricity consumption.

The scheduling algorithms account for:

- Job deadlines and execution duration.
- Available worker capacity.
- Half-hour electricity forecast intervals.
- Missing forecast data.
- Conflicts between scheduled jobs.

The carbon-aware approaches use deterministic greedy heuristics. They are not guaranteed to produce globally optimal schedules.

### Historical evaluation

The project keeps four timestamps separate:

1. **Interval time:** The electricity period being forecast or observed.
2. **Capture time:** When the API response was received.
3. **Decision time:** When the simulated schedule was selected.
4. **Evaluation time:** When later historical estimates were used to evaluate the schedule.

A scheduling decision can only use forecasts captured before that decision.

Later observations are used for evaluation, not retroactively for scheduling.

This prevents future-information leakage.

## Running locally

Tested using Python 3.12. The project is designed to run on Windows 11 with Docker Desktop and Linux containers.

No paid cloud services or API keys are required.

### 1. Build the Docker image

From the project directory:

```powershell
docker compose build
```

### 2. Run automated tests

```powershell
docker compose run --rm carbon python -m pytest -q
```

### 3. Run the demonstration

```powershell
docker compose run --rm carbon python run_pipeline.py demo
```

### 4. Open the report

```powershell
Start-Process .\data\demo\reports\latest.html
```

The demonstration uses the archived forecast included in the legacy Colab notebook. The notebook contains an earlier implementation; the commands here use the current repository modules.

A GitHub clone does not include the generated `data/` directory or the later historical observations. To reproduce the completed historical evaluation, retrieve the corresponding observations and evaluate them:

```powershell
docker compose run --rm carbon python run_pipeline.py ingest --root data/demo --start 2026-10-26T22:30:00Z --end 2026-10-28T23:00:00Z

docker compose run --rm carbon python run_pipeline.py evaluate --root data/demo

docker compose run --rm carbon python run_pipeline.py report --root data/demo
```

New API responses may contain revised historical values, so exact results can differ from the original saved evaluation.

### Run with current electricity data

```powershell
docker compose run --rm carbon python run_pipeline.py run --history-days 7
```

Open the generated report:

```powershell
Start-Process .\data\live\reports\latest.html
```

### Stop Docker services

```powershell
docker compose down
```

This does not delete the project's saved data.

The HTML report is generated locally and does not require a running web server.

## Project files

| File | Purpose |
|---|---|
| `carbon_ingest.py` | API ingestion, validation, incremental loading |
| `carbon_core.py` | Database, configuration and shared functions |
| `carbon_schedule.py` | Workload scheduling and simulation |
| `carbon_evaluate.py` | Historical evaluation |
| `carbon_report.py` | Plotly charts and HTML reporting |
| `run_pipeline.py` | Pipeline commands |
| `verify_rebuild.py` | Archived-data replay and verification |
| `sql/` | Database schema and analytical queries |
| `tests/` | Automated tests |
| `notebooks/legacy/` | Earlier Colab notebook and archived source data |

## Testing

The final implementation recorded **64 passing automated tests** on Python 3.12/Linux on November 14, 2026.

Tests cover API validation, duplicate handling, timestamp processing, forecast selection, scheduling constraints, worker capacity, emissions calculations, replay, and recovery.

Additional checks included:

- Successful real API ingestion and incremental loading.
- Historical backfill and evaluation.
- Offline reconstruction of archived electricity data.
- Repeated replay without duplicate source records.
- Deterministic scheduling results.

The Docker build and historical demonstration were subsequently executed on Windows 11 on November 30, 2026. Native Windows execution of the complete test suite has not been separately documented.

## Limitations

- All computing jobs and power-consumption assumptions are synthetic.
- The system does not control real cloud infrastructure.
- Electricity calculations use Great Britain's national-average carbon-intensity estimates.
- The scheduling approaches are heuristics, not globally optimal algorithms.
- Historical electricity intensity values are provider estimates.
- Actual electricity consumption, marginal emissions, hardware behavior, and embodied carbon are outside the simulation.
- The example results come from one scheduling scenario and cannot establish consistent emissions savings.

The goal is to demonstrate a reproducible data pipeline and evaluate forecast-based workload scheduling, rather than claim real-world carbon reductions.

## Data source

Electricity data: [NESO Carbon Intensity API](https://carbonintensity.org.uk/)

[API Documentation](https://carbon-intensity.github.io/api-definitions/) · [CC BY 4.0 License](https://creativecommons.org/licenses/by/4.0/)

This is an independent project using publicly available electricity data. It is not affiliated with or endorsed by NESO.
