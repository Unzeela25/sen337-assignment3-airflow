
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator, BranchPythonOperator
from airflow.utils.trigger_rule import TriggerRule


def ingest_evaluation_data():
    # Illustrative metrics for the assignment demonstration.
    evaluation_data = {
        "accuracy": 85.0,
        "macro_f1": 80.0,
        "data_type": "illustrative_demo"
    }

    print("AlzScreen evaluation data ingested.")
    return evaluation_data


def validate_evaluation_data(ti):
    data = ti.xcom_pull(task_ids="ingest_evaluation_data")

    if not data or "accuracy" not in data or "macro_f1" not in data:
        raise ValueError("Evaluation data is missing required metrics.")

    print("Evaluation data validation successful.")


def score_model(ti):
    data = ti.xcom_pull(task_ids="ingest_evaluation_data")

    scores = {
        "accuracy": data["accuracy"],
        "macro_f1": data["macro_f1"]
    }

    print(f"Model scores: {scores}")
    return scores


def evaluate_performance(ti):
    scores = ti.xcom_pull(task_ids="score_model")

    accuracy = scores["accuracy"]
    macro_f1 = scores["macro_f1"]

    approved = accuracy >= 80 and macro_f1 >= 75

    result = {
        "accuracy": accuracy,
        "macro_f1": macro_f1,
        "approved": approved
    }

    print(f"Evaluation result: {result}")
    return result


def select_branch(ti):
    result = ti.xcom_pull(task_ids="evaluate_performance")

    if result["approved"]:
        return "promote_model"

    return "manual_review"


def promote_model():
    print("Model passed the evaluation thresholds.")
    print("Model is approved for promotion.")


def manual_review():
    print("Model did not meet the evaluation thresholds.")
    print("Manual review is required.")


def finalize_decision():
    print("AlzScreen model evaluation pipeline completed.")


with DAG(
    dag_id="alzscreen_model_branching_pipeline",
    description="Evaluates AlzScreen model metrics and branches based on performance.",
    start_date=datetime(2026, 12, 14),
    schedule=None,
    catchup=False,
    tags=["alzscreen", "model-evaluation", "branching"],
) as dag:

    ingest = PythonOperator(
        task_id="ingest_evaluation_data",
        python_callable=ingest_evaluation_data,
        retries=2,
        retry_delay=timedelta(seconds=10),
    )

    validate = PythonOperator(
        task_id="validate_evaluation_data",
        python_callable=validate_evaluation_data,
    )

    score = PythonOperator(
        task_id="score_model",
        python_callable=score_model,
    )

    evaluate = PythonOperator(
        task_id="evaluate_performance",
        python_callable=evaluate_performance,
    )

    branch = BranchPythonOperator(
        task_id="select_branch",
        python_callable=select_branch,
    )

    promote = PythonOperator(
        task_id="promote_model",
        python_callable=promote_model,
    )

    review = PythonOperator(
        task_id="manual_review",
        python_callable=manual_review,
    )

    finalize = PythonOperator(
        task_id="finalize_decision",
        python_callable=finalize_decision,
        trigger_rule=TriggerRule.NONE_FAILED_MIN_ONE_SUCCESS,
    )

    ingest >> validate >> score >> evaluate >> branch
    branch >> [promote, review]
    [promote, review] >> finalize
