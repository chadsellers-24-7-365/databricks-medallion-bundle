# Databricks Medallion Bundle

A small, production-shaped [Databricks Asset Bundle](https://docs.databricks.com/dev-tools/bundles/) that builds a bronze → silver → gold pipeline on Unity Catalog, schedules it with a job, and ships through CI/CD.

It uses the `samples.nyctaxi.trips` table available in Databricks workspaces, so it runs without any setup data.

```mermaid
flowchart LR
    src[(samples.nyctaxi.trips)] --> bronze[bronze_trips<br/>raw + ingest time]
    bronze --> silver[silver_trips<br/>typed, quality rules]
    silver --> gold[gold_daily_zip_summary<br/>daily metrics by ZIP]
    job[[Daily job]] -. refreshes .-> bronze
```

| Layer | Table | What it does |
|---|---|---|
| Bronze | `bronze_trips` | Streams the source incrementally and records `_ingested_at`. |
| Silver | `silver_trips` | Typed, renamed columns and trip duration. Rows failing a [quality rule](src/taxi_pipeline/taxi_transforms.py) are dropped. |
| Gold | `gold_daily_zip_summary` | Daily trips, revenue and averages by pickup ZIP code. |

## Layout

```
databricks.yml                  bundle, variables, dev/prod targets
resources/
  taxi.pipeline.yml             serverless declarative pipeline (Unity Catalog)
  taxi.job.yml                  daily refresh job with failure alerts
src/taxi_pipeline/
  taxi_transforms.py            pure PySpark logic (unit-tested)
  transformations/              bronze.py, silver.py, gold.py: thin pipeline wiring
tests/                          pytest suite with a local SparkSession
.github/workflows/              CI (lint, test, validate) and CD (deploy prod)
```

Business logic lives in plain functions. The pipeline files only declare tables and wire those functions together, so the logic is testable without a cluster.

## Quick start

Requirements: [uv](https://docs.astral.sh/uv/), Java 17 (for local Spark), and the [Databricks CLI](https://docs.databricks.com/dev-tools/cli/install.html) authenticated to a Unity Catalog workspace.

```sh
uv sync                                  # install dev tools
uv run pytest                            # run unit tests locally

databricks bundle validate               # check the bundle against your workspace
databricks bundle deploy                 # deploy to your dev sandbox
databricks bundle run taxi_job           # run the pipeline once
```

The `dev` target writes to `dev.taxi_<your_name>`, prefixes resource names with your username and pauses the schedule. Override any variable with `--var`, for example `--var catalog=sandbox`.

## Targets

| | `dev` (default) | `prod` |
|---|---|---|
| Mode | `development` | `production` |
| Tables | `dev.taxi_<user>` | `prod.taxi` |
| Runs as | You | Service principal |
| Schedule | Paused | Daily, 06:00 UTC |
| Deployed by | You, from your machine | GitHub Actions, on merge to `main` |

## CI/CD

- **CI** (every pull request): `ruff` lint and format checks, then `pytest`. When a workspace is configured, it also runs `databricks bundle validate --target prod`.
- **CD** (merge to `main`): validates and deploys the `prod` target through the `production` GitHub environment. Add required reviewers to that environment for an approval gate.

CI/CD authenticates with [workload identity federation](https://docs.databricks.com/dev-tools/auth/provider-github.html) (GitHub OIDC), so no long-lived Databricks secrets are stored. To enable it:

1. Create a service principal with access to the `prod` catalog, and add a GitHub federation policy for this repository.
2. Add repository **variables** (not secrets): `DATABRICKS_HOST`, `DATABRICKS_CLIENT_ID` (the service principal's application ID) and `NOTIFICATION_EMAIL`.
3. Create the `prod` catalog, or point the `prod` target at an existing one in `databricks.yml`.

Until `DATABRICKS_HOST` is set, the workspace jobs are skipped and CI runs lint and tests only.

## Design choices

- **Keep it simple.** One pipeline, one job, two targets. No custom frameworks.
- **Serverless + Unity Catalog.** No cluster sizing, with governance and lineage built in.
- **Data quality in the pipeline.** Expectations drop bad rows at silver and report them in pipeline metrics.
- **Least privilege in production.** Production runs as a service principal; people deploy only to their own sandbox.

## License

[MIT](LICENSE) · Built by [Chad Sellers](https://chadsellers-ai.pages.dev/)
