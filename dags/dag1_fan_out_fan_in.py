
from datetime import datetime
from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.utils.trigger_rule import TriggerRule


def load_mri_metadata():
    records = [
        {"subject": "S001", "label": "Non-Demented"},
        {"subject": "S002", "label": "Dementia"},
        {"subject": "S003", "label": "Non-Demented"},
        {"subject": "S004", "label": "Dementia"},
    ]
    print(f"Loaded {len(records)} MRI metadata records.")
    return records


def clean_metadata(ti):
    records = ti.xcom_pull(task_ids="load_mri_metadata")
    cleaned = [
        record for record in records
        if record.get("subject") and record.get("label")
    ]
    print(f"Cleaned records: {len(cleaned)}")
    return cleaned


def check_missing_fields(ti):
    records = ti.xcom_pull(task_ids="clean_metadata")
    missing = [
        record for record in records
        if not record.get("subject") or not record.get("label")
    ]
    print(f"Missing-field records: {len(missing)}")


def check_label_values(ti):
    records = ti.xcom_pull(task_ids="clean_metadata")
    valid_labels = {"Non-Demented", "Dementia"}
    invalid = [
        record for record in records
        if record["label"] not in valid_labels
    ]
    print(f"Invalid-label records: {len(invalid)}")


def generate_quality_report():
    print("AlzScreen MRI metadata quality report generated.")
    print("Both quality checks have completed.")


with DAG(
    dag_id="alzscreen_mri_fan_out_fan_in",
    description="Processes MRI metadata and performs parallel quality checks.",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    catchup=False,
    tags=["alzscreen", "data-processing"],
) as dag:

    load = PythonOperator(
        task_id="load_mri_metadata",
        python_callable=load_mri_metadata,
    )

    clean = PythonOperator(
        task_id="clean_metadata",
        python_callable=clean_metadata,
    )

    missing_check = PythonOperator(
        task_id="check_missing_fields",
        python_callable=check_missing_fields,
    )

    label_check = PythonOperator(
        task_id="check_label_values",
        python_callable=check_label_values,
    )

    report = PythonOperator(
        task_id="generate_quality_report",
        python_callable=generate_quality_report,
        trigger_rule=TriggerRule.ALL_DONE,
    )

    load >> clean >> [missing_check, label_check] >> report
