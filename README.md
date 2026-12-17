
# SEN 337 – Assignment 3: Working Airflow DAGs

**Name:** Unzeela Imran  
**Enrollment Number:** 02-131232-031  
**GitHub Repository:** https://github.com/Unzeela25/sen337-assignment3-airflow

## Project Overview

This project implements three Apache Airflow DAGs based on the AlzScreen project domain. The workflows demonstrate task dependencies, parallel execution, branching, XCom communication, retries, scheduling, and idempotent report generation.

The workflows use lightweight illustrative data so that each DAG can execute locally in under two minutes. No actual deep learning model training is performed by these DAGs.

## DAG 1: AlzScreen MRI Fan-out/Fan-in

**File:** `dags/dag1_fan_out_fan_in.py`  
**DAG ID:** `alzscreen_mri_fan_out_fan_in`

This workflow simulates an MRI metadata quality-processing pipeline.

Tasks:
1. Load MRI metadata.
2. Clean metadata records.
3. Check for missing fields.
4. Check label values.
5. Generate a quality report.

The two quality-check tasks execute in parallel after metadata cleaning. The final reporting task uses `TriggerRule.ALL_DONE`, allowing it to execute after both checks finish, regardless of their individual outcomes.

### Graph View

![DAG 1 Graph](screenshots/dag1_graph.png)

## DAG 2: AlzScreen Branching Model Evaluation

**File:** `dags/dag2_branching_pipeline.py`  
**DAG ID:** `alzscreen_model_branching_pipeline`

This workflow demonstrates a model evaluation pipeline using illustrative evaluation metrics.

Tasks:
1. Ingest evaluation data.
2. Validate evaluation data.
3. Score the model.
4. Evaluate performance against thresholds.
5. Select a branch.
6. Promote the model if thresholds are met.
7. Send the model for manual review otherwise.
8. Finalize the decision.

The workflow uses XCom to pass data between tasks. The ingestion task is configured with two retries and a retry delay of ten seconds. A `BranchPythonOperator` selects the appropriate path. The final task uses `TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS` to run after the selected branch succeeds.

The metrics in this DAG are illustrative demonstration values, not actual AlzScreen experimental results.

### Graph View

![DAG 2 Graph](screenshots/dag2_graph.png)

## DAG 3: AlzScreen Scheduled Screening Report

**File:** `dags/dag3_scheduled_idempotent.py`  
**DAG ID:** `alzscreen_scheduled_screening_report`

This workflow simulates the preparation and generation of a daily screening summary.

Tasks:
1. Prepare report data.
2. Generate a daily report using `BashOperator`.
3. Verify the generated report.
4. Complete the pipeline.

The DAG uses the `@daily` schedule. Its output filename includes the logical date, for example:

`screening_report_2026-12-16.txt`

The Bash command uses output redirection to overwrite the same date-specific file if the same logical date is run again. This makes report generation idempotent for a given logical date.

**Catchup choice:** `catchup=False` is deliberately configured for all three DAGs. The first two DAGs are demonstration workflows that are triggered manually, while the scheduled reporting DAG should generate reports for current scheduled runs rather than automatically creating historical runs from its start date.

### Graph View

![DAG 3 Graph](screenshots/dag3_graph.png)

## Successful DAG Runs

The following screenshot shows successful executions of all three workflows.

![Successful DAG Runs](screenshots/successful_runs.png)

## Technology and Environment

- Apache Airflow 2.10.5
- Python 3.12
- PostgreSQL
- LocalExecutor
- Ubuntu 24.04 through WSL2

All workflows are executed locally without cloud infrastructure or paid services.

## Installation and Setup

### 1. Create and activate a virtual environment

```bash
python3 -m venv airflow_venv
source airflow_venv/bin/activate
python -m pip install --upgrade pip
```

### 2. Install Apache Airflow

Use the official Airflow constraints file for the selected Airflow and Python versions:

```bash
AIRFLOW_VERSION=2.10.5
PYTHON_VERSION=3.12
CONSTRAINT_URL="https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYTHON_VERSION}.txt"

python -m pip install "apache-airflow==${AIRFLOW_VERSION}" --constraint "${CONSTRAINT_URL}"
```

Install the PostgreSQL driver:

```bash
python -m pip install psycopg2-binary
```

### 3. Configure Airflow

Configure PostgreSQL and create an Airflow database and database user before starting Airflow.

Set the following environment variables in each terminal:

```bash
export AIRFLOW_HOME="$HOME/airflow"
export AIRFLOW__CORE__EXECUTOR=LocalExecutor
export AIRFLOW__DATABASE__SQL_ALCHEMY_CONN="postgresql+psycopg2://USER:PASSWORD@localhost:5432/airflow"
export AIRFLOW__CORE__DAGS_FOLDER="$HOME/sen337-assignment3-airflow/dags"
```

Replace `USER` and `PASSWORD` with the PostgreSQL credentials configured on the local machine.

Initialize the Airflow database:

```bash
airflow db migrate
```

Create an Airflow administrator account:

```bash
airflow users create \
  --username admin \
  --firstname Admin \
  --lastname User \
  --role Admin \
  --email admin@example.com
```

Follow the prompts to set the administrator password.

### 4. Start Airflow

Open two separate terminals, activate the virtual environment, and configure the environment variables in each terminal.

In the first terminal:

```bash
airflow scheduler
```

In the second terminal:

```bash
airflow webserver --port 8080
```

Open the Airflow web interface:

`http://localhost:8080`

Log in using the administrator account.

### 5. Verify the DAGs

Check that all DAG files load without import errors:

```bash
airflow dags list
airflow dags list-import-errors
```

The three DAGs can be triggered and monitored through the Airflow web interface.

## Repository Structure

```text
sen337-assignment3-airflow/
├── dags/
│   ├── dag1_fan_out_fan_in.py
│   ├── dag2_branching_pipeline.py
│   └── dag3_scheduled_idempotent.py
├── reports/
│   ├── screening_report_2026-12-15.txt
│   └── screening_report_2026-12-16.txt
├── screenshots/
│   ├── dag1_graph.png
│   ├── dag2_graph.png
│   ├── dag3_graph.png
│   └── successful_runs.png
├── .gitignore
├── README.md
└── requirements.txt
```
