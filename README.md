# Carbon-Aware Workload Scheduling

A data pipeline that uses Great Britain's electricity carbon-intensity forecasts to simulate when flexible computing jobs could run with lower estimated emissions.

## Features

- Collects and archives electricity data and forecasts.
- Stores historical values and forecast versions in DuckDB and Parquet.
- Compares three scheduling strategies under deadlines and worker limits.
- Evaluates scheduling decisions using later historical estimates.
- Generates an HTML report with Plotly charts.

## Tech stack

Python, Pandas, SQL, DuckDB, Parquet, Plotly, Docker and pytest.

## Run locally

Start Docker Desktop and run in PowerShell:

```powershell
docker compose build
docker compose run --rm carbon python run_pipeline.py demo
Start-Process .\data\demo\reports\latest.html
```

For current electricity data:

```powershell
docker compose run --rm carbon python run_pipeline.py run --history-days 7
Start-Process .\data\live\reports\latest.html
```

## Data

[NESO Carbon Intensity API](https://carbonintensity.org.uk/) ([CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)). Computing jobs are synthetic; no real workloads are dispatched.

In one historical simulation, carbon-aware scheduling predicted 9.8% lower emissions but later estimates indicated 18.7% higher emissions than the earliest-feasible baseline. These are simulated results, not measured savings.

The demo uses an archived forecast. Later historical estimates must be retrieved separately for evaluation, and revised API data may change the results.
