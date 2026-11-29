
import json
import os
import time
import boto3

from urllib.request import Request, urlopen
from urllib.parse import urlencode, unquote_plus
from urllib.error import HTTPError, URLError

from airflow.sdk import dag, task, get_current_context
from airflow.exceptions import AirflowSkipException
from airflow.models.connection import Connection
from pendulum import datetime


# =====================================================
# CONFIGURATION
# =====================================================

# =====================================================
# CONFIGURATION
# =====================================================

DATABRICKS_HOST = os.environ["DATABRICKS_HOST"].rstrip("/")
DATABRICKS_TOKEN = os.environ["DATABRICKS_TOKEN"]

BRONZE_JOB_ID = int(os.environ["BRONZE_JOB_ID"])
SILVER_JOB_ID = int(os.environ["SILVER_JOB_ID"])
GOLD_JOB_ID = int(os.environ["GOLD_JOB_ID"])

AWS_REGION = os.environ.get("AWS_REGION", "ap-south-1")

SQS_QUEUE_URL = os.environ["SQS_QUEUE_URL"]

EXPECTED_BUCKET = os.environ["S3_BUCKET_NAME"]
EXPECTED_PREFIX = os.environ.get(
    "S3_INPUT_PREFIX",
    "raw/paysim/transactions/"
)

TEST_FILE = "paysim_sqs_test.csv"
# =====================================================
# AWS CLIENT
# =====================================================

def get_sqs_client():

    connection = Connection.get_connection_from_secrets(
        "aws_default"
    )

    session = boto3.Session(
        aws_access_key_id=connection.login,
        aws_secret_access_key=connection.password,
        region_name=AWS_REGION
    )

    return session.client("sqs")


# =====================================================
# DATABRICKS API HELPER
# =====================================================

def trigger_and_monitor_job(job_id, job_name, notebook_params=None):

    headers = {
        "Authorization": f"Bearer {DATABRICKS_TOKEN}",
        "Content-Type": "application/json"
    }

    def api_request(url, method="GET", payload=None):

        data = None

        if payload is not None:
            data = json.dumps(payload).encode("utf-8")

        request = Request(
            url,
            data=data,
            headers=headers,
            method=method
        )

        try:
            with urlopen(request, timeout=60) as response:
                return json.loads(
                    response.read().decode("utf-8")
                )

        except HTTPError as e:

            error_details = e.read().decode(
                "utf-8",
                errors="replace"
            )

            print("Databricks HTTP Status:", e.code)
            print("Databricks Error:", error_details)

            raise

        except URLError as e:

            raise RuntimeError(
                f"Could not connect to Databricks: {e.reason}"
            ) from e

    trigger_payload = {
        "job_id": job_id
    }

    if notebook_params:
        trigger_payload["notebook_params"] = notebook_params

    result = api_request(
        f"{DATABRICKS_HOST}/api/2.1/jobs/run-now",
        method="POST",
        payload=trigger_payload
    )

    run_id = result["run_id"]

    print(f"{job_name} Job ID:", job_id)
    print(f"{job_name} Run ID:", run_id)

    deadline = time.monotonic() + 7200

    while time.monotonic() < deadline:

        query = urlencode({"run_id": run_id})

        status_url = (
            f"{DATABRICKS_HOST}/api/2.1/jobs/runs/get?{query}"
        )

        status = api_request(status_url)

        state = status["state"]

        life_cycle = state["life_cycle_state"]
        result_state = state.get("result_state")

        print(f"{job_name} lifecycle:", life_cycle)
        print(f"{job_name} result:", result_state)

        if life_cycle == "TERMINATED":

            if result_state == "SUCCESS":
                print(f"{job_name} completed successfully!")
                return

            raise RuntimeError(
                f"{job_name} failed: {state}"
            )

        if life_cycle in ("SKIPPED", "INTERNAL_ERROR"):
            raise RuntimeError(
                f"{job_name} ended unexpectedly: {state}"
            )

        time.sleep(30)

    raise TimeoutError(
        f"{job_name} did not finish within 2 hours."
    )


# =====================================================
# MAIN AIRFLOW DAG
# =====================================================

@dag(
    dag_id="banking_fraud_analytics_pipeline",
    start_date=datetime(2026, 11, 1, tz="Asia/Kolkata"),
    schedule="*/1 * * * *",
    catchup=False,
    max_active_runs=1,
    is_paused_upon_creation=False,
    tags=["banking", "fraud", "databricks", "sqs"]
)

def banking_fraud_pipeline():

    # ---------------------------------------------
    # TASK 1: RECEIVE SQS MESSAGE
    # ---------------------------------------------

    @task
    def receive_sqs_message():

        context = get_current_context()

        dag_run = context.get("dag_run")
        conf = (dag_run.conf or {}) if dag_run else {}

        # Support manual runs with an explicit S3 path
        if conf.get("s3_path"):

            s3_path = conf["s3_path"]

            if not s3_path.startswith(
                f"s3://{EXPECTED_BUCKET}/{EXPECTED_PREFIX}"
            ):
                raise ValueError("Invalid PaySim S3 input path")

            print("Manual S3 input:", s3_path)

            return {
                "s3_path": s3_path,
                "receipt_handle": None
            }

        sqs = get_sqs_client()

        # Discard known test notifications safely
        for attempt in range(5):

            response = sqs.receive_message(
                QueueUrl=SQS_QUEUE_URL,
                MaxNumberOfMessages=1,
                WaitTimeSeconds=20,
                VisibilityTimeout=43200
            )

            messages = response.get("Messages", [])

            if not messages:
                print("No SQS messages available.")
                raise AirflowSkipException(
                    "No new S3 upload notification."
                )

            message = messages[0]

            body = json.loads(message["Body"])

            # S3 configuration test event
            if body.get("Event") == "s3:TestEvent":

                print("Discarding S3 TestEvent.")

                sqs.delete_message(
                    QueueUrl=SQS_QUEUE_URL,
                    ReceiptHandle=message["ReceiptHandle"]
                )

                continue

            records = body.get("Records", [])

            if not records:
                raise ValueError(
                    "SQS message has no S3 Records."
                )

            record = records[0]

            bucket = record["s3"]["bucket"]["name"]

            key = unquote_plus(
                record["s3"]["object"]["key"]
            )

            print("S3 bucket:", bucket)
            print("S3 object:", key)

            # Discard only our known test CSV
            if key == EXPECTED_PREFIX + TEST_FILE:

                print("Discarding SQS test CSV notification.")

                sqs.delete_message(
                    QueueUrl=SQS_QUEUE_URL,
                    ReceiptHandle=message["ReceiptHandle"]
                )

                continue

            # Validate incoming S3 object
            if bucket != EXPECTED_BUCKET:
                raise ValueError("Unexpected S3 bucket.")

            if not key.startswith(EXPECTED_PREFIX):
                raise ValueError("Unexpected S3 object prefix.")

            if not key.lower().endswith(".csv"):
                raise ValueError("Only CSV files are supported.")

            event_name = record.get("eventName", "")

            if not event_name.startswith("ObjectCreated:"):
                raise ValueError("Unsupported S3 event type.")

            s3_path = f"s3://{bucket}/{key}"

            print("Validated S3 path:", s3_path)

            return {
                "s3_path": s3_path,
                "receipt_handle": message["ReceiptHandle"]
            }

        raise AirflowSkipException(
            "Only test notifications were found."
        )


    # ---------------------------------------------
    # TASK 2: BRONZE INGESTION
    # ---------------------------------------------

    @task
    def bronze_ingestion(message):

        s3_path = message["s3_path"]

        print("Bronze input S3 path:", s3_path)

        trigger_and_monitor_job(
            job_id=BRONZE_JOB_ID,
            job_name="Bronze",
            notebook_params={
                "s3_path": s3_path
            }
        )


    # ---------------------------------------------
    # TASK 3: SILVER TRANSFORMATION
    # ---------------------------------------------

    @task
    def silver_transformation():

        trigger_and_monitor_job(
            job_id=SILVER_JOB_ID,
            job_name="Silver"
        )


    # ---------------------------------------------
    # TASK 4: GOLD ANALYTICS
    # ---------------------------------------------

    @task
    def gold_analytics():

        trigger_and_monitor_job(
            job_id=GOLD_JOB_ID,
            job_name="Gold"
        )


    # ---------------------------------------------
    # TASK 5: DELETE SQS MESSAGE
    # ---------------------------------------------

    @task
    def delete_sqs_message(message):

        receipt_handle = message.get("receipt_handle")

        # Manual runs do not have an SQS message
        if not receipt_handle:
            print("Manual run: no SQS message to delete.")
            return

        sqs = get_sqs_client()

        sqs.delete_message(
            QueueUrl=SQS_QUEUE_URL,
            ReceiptHandle=receipt_handle
        )

        print("SQS message deleted successfully.")


    # ---------------------------------------------
    # TASK DEPENDENCIES
    # ---------------------------------------------

    message = receive_sqs_message()

    bronze = bronze_ingestion(message)
    silver = silver_transformation()
    gold = gold_analytics()

    delete_message = delete_sqs_message(message)

    message >> bronze >> silver >> gold >> delete_message


banking_fraud_pipeline()
