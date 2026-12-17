
from datetime import timedelta
import json
import pendulum  # type: ignore
import os

from airflow.sdk import dag, get_current_context  # type: ignore
from airflow.utils.task_group import TaskGroup  # type: ignore

from airflow.providers.docker.operators.docker import DockerOperator  # type: ignore
from docker.types import Mount  # type: ignore

from airflow.providers.standard.operators.python import PythonOperator # type: ignore
from airflow.providers.postgres.hooks.postgres import PostgresHook # type: ignore

from airflow.exceptions import AirflowException # type: ignore
from airflow.utils.trigger_rule import TriggerRule # type: ignore
from airflow.utils.state import State # type: ignore

# --------------------------------------------------
# PROJECT CONFIGURATION
# --------------------------------------------------

PROJECT_PATH = os.environ["MOVEX_PROJECT_PATH"]

SPARK_IMAGE = "movex-spark:glue6.0"

PIPELINE_RUN_ID = "{{ ti.xcom_pull(task_ids='create_pipeline_audit') }}"

RAW_PATH = "{{ var.value.MOVEX_RAW_PATH }}"

BRONZE_PATH = "{{ var.value.MOVEX_BRONZE_PATH }}"

SILVER_ACCEPTED_PATH = "{{ var.value.MOVEX_SILVER_ACCEPTED_PATH }}"

SILVER_REJECTED_PATH = "{{ var.value.MOVEX_SILVER_REJECTED_PATH }}"


# --------------------------------------------------
# COMMON SPARK TASK CONFIGURATION
# --------------------------------------------------

def create_spark_task(
    task_id,
    module,
    arguments,
    environment=None,
    do_xcom_push=False
):

    task_environment = {
        "PYTHONPATH": "/home/hadoop/workspace/src",
    }

    if environment:
        task_environment.update(environment)

    return DockerOperator(
        task_id=task_id,

        image=SPARK_IMAGE,

        command=[
            "-m",
            module,
            *arguments,
        ],

        docker_url="unix://var/run/docker.sock",
        api_version="auto",

        working_dir="/home/hadoop/workspace",

        environment=task_environment,

        mounts=[
            Mount(
                source=PROJECT_PATH,
                target="/home/hadoop/workspace",
                type="bind",
            )
        ],

        mount_tmp_dir=False,
        auto_remove="force",

        pool="movex_spark_pool",

        retries=2,
        retry_delay=timedelta(minutes=2),

        do_xcom_push=do_xcom_push,
        xcom_all=False
    )


# --------------------------------------------------
# BRONZE TASK CREATION
# --------------------------------------------------

def create_bronze_task(task_id, dataset, raw_file):

    return create_spark_task(
        task_id=task_id,

        module="ingestion.ingest_files",

        arguments=[
            "--dataset", dataset,
            "--pipeline-run-id", PIPELINE_RUN_ID,
            "--raw-file", f"{RAW_PATH}{raw_file}",
            "--bronze-path", BRONZE_PATH,
        ],
    )


# --------------------------------------------------
# SILVER TASK CREATION
# --------------------------------------------------

def create_silver_task(task_id, dataset):

    return create_spark_task(
        task_id=task_id,

        module="transformations.process_data",

        arguments=[
            "--dataset", dataset,
            "--pipeline-run-id", PIPELINE_RUN_ID,
            "--bronze-path", BRONZE_PATH,
            "--silver-accepted-path", SILVER_ACCEPTED_PATH,
            "--silver-rejected-path", SILVER_REJECTED_PATH,
        ],

        do_xcom_push=True
    )


# --------------------------------------------------
# GOLD TASK CREATION
# --------------------------------------------------

def create_gold_task(task_id, dataset):

    return create_spark_task(
        task_id=task_id,

        module="loading.load_data",

        arguments=[
            "--dataset", dataset,
            "--pipeline-run-id", PIPELINE_RUN_ID,
            "--silver-accepted-path", SILVER_ACCEPTED_PATH,
        ],

        environment={
            "MOVEX_DB_HOST": "{{ conn.movex_postgres.host }}",
            "MOVEX_DB_PORT": "{{ conn.movex_postgres.port }}",
            "MOVEX_DB_NAME": "{{ conn.movex_postgres.schema }}",
            "MOVEX_DB_USER": "{{ conn.movex_postgres.login }}",
            "MOVEX_DB_PASSWORD": "{{ conn.movex_postgres.password }}",
        },
    )

# --------------------------------------------------
# AGGREGATE PIPELINE AUDIT METRICS
# --------------------------------------------------
def aggregate_silver_metrics(**context):

    ti = context["ti"]

    silver_tasks = [
        "silver.process_trips",
        "silver.process_customers",
        "silver.process_vehicles",
        "silver.process_context"
    ]

    total_metrics = {
        "input_record_count": 0,
        "valid_record_count": 0,
        "warning_record_count": 0,
        "rejected_record_count": 0
    }

    for task_id in silver_tasks:

        task_metrics = ti.xcom_pull(
            task_ids=task_id,
            key="return_value"
        )

        if not task_metrics:
            raise ValueError(
                f"Missing Silver metrics from task: {task_id}"
            )

        if isinstance(task_metrics, str):
            task_metrics = json.loads(task_metrics)

        for metric in total_metrics:
            total_metrics[metric] += task_metrics[metric]

    if total_metrics["rejected_record_count"] > 0:
        highest_severity = "ERROR"
    elif total_metrics["warning_record_count"] > 0:
        highest_severity = "WARNING"
    else:
        highest_severity = "NONE"

    result = {
        **total_metrics,
        "highest_dq_severity": highest_severity
    }

    print(f"AGGREGATED_SILVER_METRICS: {json.dumps(result)}")

    return result

# --------------------------------------------------
# AUDIT PIPELINE CREATION CREATION
# --------------------------------------------------
def create_pipeline_audit(**context):

    postgres_hook = PostgresHook(
        postgres_conn_id="movex_postgres"
    )

    airflow_run_id = context["dag_run"].run_id

    sql = """
        INSERT INTO metadata.pipeline_audit (
            pipeline_name,
            airflow_run_id
        )
        VALUES (%s, %s)

        ON CONFLICT (airflow_run_id)
        DO UPDATE SET
            airflow_run_id = EXCLUDED.airflow_run_id

        RETURNING pipeline_run_id;
    """

    result = postgres_hook.get_first(
        sql,
        parameters=("MoveX", airflow_run_id),
    )

    if result is None:
        raise RuntimeError(
            "Unable to create or retrieve MoveX pipeline audit record"
        )

    pipeline_run_id = str(result[0])

    print(
        f"Pipeline audit initialized. "
        f"Pipeline Run ID: {pipeline_run_id}"
    )

    return pipeline_run_id

# --------------------------------------------------
# FINAL PIPELINE AUDITING
# --------------------------------------------------
def finalize_pipeline_audit():

    context = get_current_context()
    ti = context["ti"]
    dag_run = context["dag_run"]

    airflow_run_id = dag_run.run_id

    # Retrieve task states for this DAG run
    task_states_by_run = ti.get_task_states(
        dag_id=ti.dag_id,
        run_ids=[airflow_run_id]
    )

    task_states = task_states_by_run.get(airflow_run_id, {})

    unsuccessful_tasks = []

    for task_id, task_state in task_states.items():

        if task_id == "finalize_pipeline_audit":
            continue

        state = getattr(task_state, "value", task_state)

        if str(state).lower() != "success":
            unsuccessful_tasks.append(task_id)

    # Retrieve metrics only if every other task succeeded
    silver_metrics = None

    if not unsuccessful_tasks:

        silver_metrics = ti.xcom_pull(
            task_ids="aggregate_silver_metrics",
            key="return_value"
        )

        if isinstance(silver_metrics, str):
            try:
                silver_metrics = json.loads(silver_metrics)
            except json.JSONDecodeError:
                silver_metrics = None

        if not isinstance(silver_metrics, dict):
            unsuccessful_tasks.append("aggregate_silver_metrics")
            silver_metrics = None

    # Determine pipeline status
    if unsuccessful_tasks:

        status = "FAILED"

        error_message = (
            "Pipeline execution failed. Unsuccessful task(s): "
            + ", ".join(unsuccessful_tasks)
        )

    else:

        status = "SUCCESS"
        error_message = None

    # Prepare metrics
    if silver_metrics is not None:

        input_count = silver_metrics["input_record_count"]
        valid_count = silver_metrics["valid_record_count"]
        warning_count = silver_metrics["warning_record_count"]
        rejected_count = silver_metrics["rejected_record_count"]
        highest_severity = silver_metrics["highest_dq_severity"]

    else:

        input_count = None
        valid_count = None
        warning_count = None
        rejected_count = None
        highest_severity = None

    # Update pipeline audit
    postgres_hook = PostgresHook(
        postgres_conn_id="movex_postgres"
    )

    sql = """
        UPDATE metadata.pipeline_audit
        SET
            status = %s,
            run_completed_at = CURRENT_TIMESTAMP,
            error_message = %s,
            input_record_count = %s,
            valid_record_count = %s,
            warning_record_count = %s,
            rejected_record_count = %s,
            highest_dq_severity = %s
        WHERE airflow_run_id = %s
        RETURNING pipeline_run_id;
    """

    parameters = (
        status,
        error_message,
        input_count,
        valid_count,
        warning_count,
        rejected_count,
        highest_severity,
        airflow_run_id
    )

    result = postgres_hook.get_first(
        sql,
        parameters=parameters
    )

    if result is None:
        raise AirflowException(
            f"Could not update audit record for {airflow_run_id}"
        )

    print(
        f"Pipeline audit updated. "
        f"Run ID: {result[0]}, Status: {status}"
    )

    if unsuccessful_tasks:
        raise AirflowException(error_message)


# --------------------------------------------------
# MOVEX PIPELINE DAG
# --------------------------------------------------

@dag(
    dag_id="movex_pipeline",

    description="Complete MoveX Bronze, Silver and Gold pipeline",

    schedule=None,

    start_date=pendulum.datetime(2026, 12, 1, tz="UTC"),

    catchup=False,

    max_active_runs=1,

    tags=["movex", "pipeline", "data-engineering"],
)
def movex_pipeline():

    create_audit = PythonOperator(
        task_id="create_pipeline_audit",
        python_callable=create_pipeline_audit,
    )

    # ==============================================
    # BRONZE TASK GROUP
    # ==============================================

    with TaskGroup(group_id="bronze") as bronze:

        ingest_trips = create_bronze_task(
            task_id="ingest_trips",
            dataset="trips",
            raw_file="JC-202608-citibike-tripdata.csv",
        )

        ingest_customers = create_bronze_task(
            task_id="ingest_customers",
            dataset="customers",
            raw_file="customers.csv",
        )

        ingest_vehicles = create_bronze_task(
            task_id="ingest_vehicles",
            dataset="vehicles",
            raw_file="vehicles.csv",
        )

        ingest_context = create_bronze_task(
            task_id="ingest_context",
            dataset="context",
            raw_file="trip_context.csv",
        )


    # ==============================================
    # SILVER TASK GROUP
    # ==============================================

    with TaskGroup(group_id="silver") as silver:

        process_trips = create_silver_task(
            task_id="process_trips",
            dataset="trips",
        )

        process_customers = create_silver_task(
            task_id="process_customers",
            dataset="customers",
        )

        process_vehicles = create_silver_task(
            task_id="process_vehicles",
            dataset="vehicles",
        )

        process_context = create_silver_task(
            task_id="process_context",
            dataset="contexts",
        )


    # ==============================================
    # GOLD TASK GROUP
    # ==============================================

    with TaskGroup(group_id="gold") as gold:

        load_customers = create_gold_task(
            task_id="load_customers",
            dataset="customers",
        )

        load_vehicles = create_gold_task(
            task_id="load_vehicles",
            dataset="vehicles",
        )

        load_trips = create_gold_task(
            task_id="load_trips",
            dataset="trips",
        )

        load_customers >> load_trips
        load_vehicles >> load_trips

    aggregate_silver = PythonOperator(
        task_id="aggregate_silver_metrics",
        python_callable=aggregate_silver_metrics
    )

    finalize_audit = PythonOperator(
        task_id="finalize_pipeline_audit",

        python_callable=finalize_pipeline_audit,

        trigger_rule=TriggerRule.ALL_DONE,
    )


    # ==============================================
    # PIPELINE DEPENDENCIES
    # ==============================================

    create_audit >> bronze >> silver >> aggregate_silver >> gold >> finalize_audit


movex_pipeline()
