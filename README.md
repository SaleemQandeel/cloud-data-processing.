# Cloud-Based Parallel Data Processing Service

NYC Yellow Taxi (2024) analytics service built on **Microsoft Fabric / OneLake**, **PySpark**, **Node.js / Express**, **MongoDB**, and a **Bootstrap + Chart.js** dashboard.

## Structure

- `app.js`, `index.js`, `auth/`, `config/`, `controllers/`, `models/`, `routes/`, `services/` — Express REST API connected to MongoDB and Microsoft Fabric / OneLake.
- `frontend/` — Web dashboard (upload datasets, submit/monitor jobs, view analytics, MLlib results, and benchmark charts).
- `spark_jobs/` — PySpark modules (`taxi_analysis.py`, `taxi_helpers.py`, `benchmark_runner.py`).
- `fabric_notebook/` — Fabric notebooks (`Fabric_Taxi_Analysis.ipynb` for API-triggered runs, `Fabric_Taxi_Benchmark.ipynb` for manual scaling runs).
- `requirements.txt` — Python dependencies for local Spark runs.
- `.env.example` — Required environment variable names (copy to `.env` and fill in your credentials).

## Running Locally

### 1. Backend (port 5000)

```bash
npm install
cp .env.example .env   # then fill in MongoDB and Fabric values
npm start
```

Main endpoints:
- `GET /api/datasets`
- `POST /api/datasets/upload` (`multipart/form-data`, field: `dataset`, max 100 MB, CSV/JSON/Parquet)
- `POST /api/datasets/register`
- `GET /api/jobs`
- `POST /api/jobs/run`
- `GET /api/jobs/:id`
- `GET /api/jobs/:id/results`

### 2. Frontend (port 8080)

Make sure `frontend/config.js` points to your backend URL (default `http://localhost:5000`), then serve the folder:

```bash
cd frontend
python -m http.server 8080
```

Open `http://localhost:8080`.

## Fabric OneLake Layout

Lakehouse `taxi_lakehouse` (workspace `spark-project`):
- `Files/inputs/` — uploaded Parquet, CSV, or JSON datasets.
- `Files/outputs/<job_id>/result.json` — main analysis output JSON.
- `Files/outputs/<job_id>/tasks/*.json` — 7 per-task JSON files (`data_prep`, `overview`, `time_aggregation`, `top_zones`, `feature_correlation`, `linear_regression`, `kmeans`).
- `Files/benchmarks/benchmark_results.json` — manual scaling benchmark output (`N = 1, 2, 4, 8`).
