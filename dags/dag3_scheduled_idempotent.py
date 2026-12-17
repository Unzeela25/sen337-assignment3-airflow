
from datetime import datetime
from pathlib import Path

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.operators.bash import BashOperator


PROJECT_DIR = Path(__file__).resolve().parents[1]
REPORT_DIR = PROJECT_DIR / "reports"


def prepare_report_data():
    """Prepare a lightweight AlzScreen screening summary."""

    summary = {
        "total_records": 100,
        "processed_records": 100,
        "status": "completed"
    }

    print("AlzScreen screening data prepared.")
    print(f"Summary: {summary}")

    return summary


def verify_daily_report(**context):
    """Verify that the date-specific report was generated."""

    logical_date = context["ds"]
    report_file = REPORT_DIR / f"screening_report_{logical_date}.txt"

    if not report_file.exists():
        raise FileNotFoundError(
            f"Report not found: {report_file}"
        )

    print(f"Report verified successfully: {report_file}")


def complete_pipeline():
    print("AlzScreen scheduled reporting pipeline completed.")
    print("Daily report is ready.")


with DAG(
    dag_id="alzscreen_scheduled_screening_report",
    description="Generates date-specific AlzScreen screening reports.",
    start_date=datetime(2026, 12, 14),
    schedule="@daily",
    catchup=False,
    tags=["alzscreen", "scheduled", "reporting"],
) as dag:

    prepare_data = PythonOperator(
        task_id="prepare_report_data",
        python_callable=prepare_report_data,
    )

    generate_report = BashOperator(
        task_id="generate_daily_report",
        bash_command=(
            "mkdir -p '{{ params.report_dir }}' && "
            "printf 'AlzScreen Screening Summary\\n"
            "Logical Date: {{ ds }}\\n"
            "Total Records: {{ ti.xcom_pull(task_ids=\"prepare_report_data\")[\"total_records\"] }}\\n"
            "Processed Records: {{ ti.xcom_pull(task_ids=\"prepare_report_data\")[\"processed_records\"] }}\\n"
            "Status: {{ ti.xcom_pull(task_ids=\"prepare_report_data\")[\"status\"] }}\\n' "
            "> '{{ params.report_dir }}/screening_report_{{ ds }}.txt'"
        ),
        params={"report_dir": str(REPORT_DIR)},
    )

    verify_report = PythonOperator(
        task_id="verify_daily_report",
        python_callable=verify_daily_report,
    )

    complete = PythonOperator(
        task_id="complete_pipeline",
        python_callable=complete_pipeline,
    )

    prepare_data >> generate_report >> verify_report >> complete
