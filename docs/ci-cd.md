# CI/CD — GitHub Actions

This document describes the three GitHub Actions workflows that automate testing, transformation, and deployment for this pipeline.

---

## Overview

There are no manually managed servers, Airflow instances, or deployment scripts to run by hand in production. Three workflows cover the full automation surface:

| Workflow | File | Trigger | What it does |
|----------|------|---------|-------------|
| dbt CI | [`dbt_ci.yml`](../.github/workflows/dbt_ci.yml) | Push or PR to `main` | Compiles and tests dbt against an isolated CI schema |
| dbt daily run | [`dbt_daily.yml`](../.github/workflows/dbt_daily.yml) | Cron `0 6 * * *` + manual | Runs dbt against production schema every morning |
| Lambda deploy | [`lambda_deploy.yml`](../.github/workflows/lambda_deploy.yml) | Push to `main` touching `lambda/**` | Rebuilds the Lambda zip and deploys it to AWS |

---

## Workflow flow

```mermaid
flowchart TD
    PR["Pull Request\nor push to main"]
    CI["dbt CI workflow\ndbt_ci.yml"]
    COMPILE["dbt compile\n--target ci"]
    TEST["dbt test\n--target ci\nschema: weather_db_ci"]

    PUSH_MAIN["Push to main"]
    LAMBDA_CHANGED{"lambda/** files\nchanged?"}
    DEPLOY["Lambda deploy workflow\nlambda_deploy.yml"]
    BUILD["./lambda/build.sh\nproduces weather_extract.zip"]
    UPDATE["aws lambda update-function-code"]

    CRON["Cron 0 6 * * *\nor workflow_dispatch"]
    DAILY["dbt daily workflow\ndbt_daily.yml"]
    RUN["dbt run\n--target dev"]
    TEST2["dbt test\n--target dev"]

    PR --> CI
    CI --> COMPILE
    COMPILE --> TEST

    PUSH_MAIN --> LAMBDA_CHANGED
    LAMBDA_CHANGED -->|Yes| DEPLOY
    DEPLOY --> BUILD
    BUILD --> UPDATE

    CRON --> DAILY
    DAILY --> RUN
    RUN --> TEST2
```

---

## GitHub secrets and variables

GitHub Actions separates sensitive values (Secrets) from non-sensitive configuration (Variables). Configure these in your repository under **Settings → Secrets and variables → Actions**.

### Secrets (encrypted, never logged)

| Secret | Description |
|--------|-------------|
| `AWS_ACCESS_KEY_ID` | AWS access key for the dbt / Lambda deploy principal |
| `AWS_SECRET_ACCESS_KEY` | Corresponding secret key |

### Repository variables (visible in logs)

| Variable | Example value | Description |
|----------|--------------|-------------|
| `AWS_REGION` | `us-east-1` | AWS region for all services |
| `DBT_S3_STAGING_DIR` | `s3://weather-pipeline-yourname/dbt-staging/` | Athena query result staging location |
| `DBT_S3_DATA_DIR` | `s3://weather-pipeline-yourname/dbt-data/` | Where dbt writes Parquet output |
| `ATHENA_WORKGROUP` | `primary` | Athena workgroup to execute queries in |
| `LAMBDA_FUNCTION_NAME` | `weather-extract` | Lambda function name for the deploy workflow |

---

## dbt CI (`dbt_ci.yml`)

```mermaid
flowchart LR
    T["Push / PR\nto main"]
    C["actions/checkout@v4"]
    P["actions/setup-python@v5\npython 3.11"]
    I["pip install\ndbt-athena-community==1.9.5"]
    D["dbt deps"]
    CO["dbt compile\n--target ci"]
    TE["dbt test\n--target ci"]

    T --> C --> P --> I --> D --> CO --> TE
```

**Purpose:** Catch broken SQL and failing tests before they reach production.

**Key detail — isolated schema:** The CI workflow sets `DBT_SCHEMA_CI: weather_db_ci`, which maps to the `ci` output target in `profiles.yml`. This makes dbt write to a separate Glue database (`weather_db_ci`) so CI runs never overwrite the production mart tables. The CI schema can be cleaned up manually or left to accumulate (Parquet files are tiny).

**Why `compile` instead of `run`?** Running a full `dbt run` on every PR would write to S3 on every branch push, potentially conflicting with other PRs and wasting Athena scan quota. `dbt compile` validates SQL syntax and dependency resolution without executing any queries. `dbt test` then runs the actual test queries against the CI schema.

---

## dbt daily run (`dbt_daily.yml`)

```mermaid
flowchart LR
    T["Cron 0 6 UTC\nor manual dispatch"]
    C["actions/checkout@v4"]
    P["actions/setup-python@v5\npython 3.11"]
    I["pip install\ndbt-athena-community==1.9.5"]
    D["dbt deps"]
    R["dbt run\n--target dev\nschema: weather_db"]
    TE["dbt test\n--target dev"]

    T --> C --> P --> I --> D --> R --> TE
```

**Purpose:** Refresh all mart tables each morning so Metabase dashboards show yesterday's data.

**Timing:** The cron `0 6 * * *` fires at 06:00 UTC. By that point Lambda will have run 6 times since midnight, giving dbt a full 6 hours of fresh raw data to transform.

**Manual trigger:** The `workflow_dispatch` trigger lets you kick off a dbt run from the GitHub Actions UI at any time — useful after adding cities to `cities.json` or after a failed scheduled run.

---

## Lambda deploy (`lambda_deploy.yml`)

```mermaid
flowchart LR
    T["Push to main\nlambda/** changed"]
    C["actions/checkout@v4"]
    P["actions/setup-python@v5\npython 3.12"]
    B["./lambda/build.sh\nbuilds weather_extract.zip\n(manylinux wheels)"]
    U["aws lambda update-function-code\n--zip-file fileb://lambda/dist/weather_extract.zip"]

    T --> C --> P --> B --> U
```

**Purpose:** Automatically ship Lambda code changes without manual `./lambda/deploy.sh` runs.

**Path filter:** The workflow only triggers when files under `lambda/**` or the workflow file itself change. Pushes that only touch dbt models or docs do not trigger a Lambda deploy.

**Python version:** The build step uses Python 3.12 to match the Lambda runtime. `build.sh` uses `--platform manylinux2014_x86_64` to download Linux-compatible wheels even when building on the GitHub Actions `ubuntu-latest` runner.

---

## IAM principal for GitHub Actions

Both the dbt workflows and the Lambda deploy workflow use the same `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY` secrets. The IAM principal these credentials belong to needs:

**For dbt:**
- Athena: `StartQueryExecution`, `GetQueryExecution`, `GetQueryResults`, `StopQueryExecution`
- S3: `GetObject`, `PutObject`, `DeleteObject`, `ListBucket` on the pipeline bucket
- Glue: full access to `weather_db` and its tables

**For Lambda deploy:**
- `lambda:UpdateFunctionCode` on the `weather-extract` function

The dbt IAM policy template is [`infra/dbt_iam_policy.json`](../infra/dbt_iam_policy.json). You can attach an additional inline policy for the `lambda:UpdateFunctionCode` permission, or create a single combined principal.

---

## Adding new workflows

If you want to extend CI/CD — for example, running `dbt docs generate` and pushing the docs site to GitHub Pages, or adding a Slack notification on pipeline failure — add a new `.yml` file under `.github/workflows/`. The existing workflows follow a consistent pattern:

1. Check out code
2. Set up Python with the same version used locally
3. Install only the dependencies needed for this job
4. Run the commands, using env vars from secrets/variables

---

## Related docs

- [Lambda — build and deploy detail](lambda.md)
- [dbt — running dbt locally](dbt.md)
- [Architecture — scheduling summary](architecture.md)
