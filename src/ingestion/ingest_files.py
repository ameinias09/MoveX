import argparse
from pyspark.sql import SparkSession
from pyspark.sql.types import StructType, StructField, StringType
from .validate_files import inspect_csv
from .load_data import load_parquet

#RAW_TRIP_FILE = "./data/raw/2026-08/JC-202608-citibike-tripdata.csv"
#RAW_CUSTOMER_FILE = "./data/raw/2026-08/customers.csv"
#RAW_VEHICLE_FILE = "./data/raw/2026-08/vehicles.csv"
#RAW_CONTEX_FILE = "./data/raw/2026-08/trip_context.csv"
#BRONZE_FILE_PATH = "./data/bronze/2026-08/"
TRIP_SCHEMA = ["ride_id", "rideable_type", "started_at", "ended_at", "start_station_name", "start_station_id",
               "end_station_name", "end_station_id", "start_lat", "start_lng", "end_lat", "end_lng", "member_casual"]
TRIP_SCHEMA_SPARK = StructType([
    StructField("ride_id", StringType()),
    StructField("rideable_type", StringType()),
    StructField("started_at", StringType()),
    StructField("ended_at", StringType()),
    StructField("start_station_name", StringType()),
    StructField("start_station_id", StringType()),
    StructField("end_station_name", StringType()),
    StructField("end_station_id", StringType()),
    StructField("start_lat", StringType()),
    StructField("start_lng", StringType()),
    StructField("end_lat", StringType()),
    StructField("end_lng", StringType()),
    StructField("member_casual", StringType())
])

CUST_SCHEMA = ["customer_id", "first_name", "last_name", "email", "phone", "date_of_birth",
               "signup_date", "membership_type", "account_status", "home_city", "created_at", "updated_at"]
CUST_SCHEMA_SPARK = StructType([
    StructField("customer_id", StringType()),
    StructField("first_name", StringType()),
    StructField("last_name", StringType()),
    StructField("email", StringType()),
    StructField("phone", StringType()),
    StructField("date_of_birth", StringType()),
    StructField("signup_date", StringType()),
    StructField("membership_type", StringType()),
    StructField("account_status", StringType()),
    StructField("home_city", StringType()),
    StructField("created_at", StringType()),
    StructField("updated_at", StringType())
])

VEHICLE_SCHEMA = ["vehicle_id", "registration_number", "vehicle_type", "manufacturer", "model", "manufacture_year",
                  "fuel_type", "vehicle_status", "deployment_city", "commissioned_date", "retired_date", "created_at", "updated_at"]
VEHICLE_SCHEMA_SPARK = StructType([
    StructField("vehicle_id", StringType()),
    StructField("registration_number", StringType()),
    StructField("vehicle_type", StringType()),
    StructField("manufacturer", StringType()),
    StructField("model", StringType()),
    StructField("manufacture_year", StringType()),
    StructField("fuel_type", StringType()),
    StructField("vehicle_status", StringType()),
    StructField("deployment_city", StringType()),
    StructField("commissioned_date", StringType()),
    StructField("retired_date", StringType()),
    StructField("created_at", StringType()),
    StructField("updated_at", StringType())
])

CONTEXT_SCHEMA = ["source_ride_id", "source_file", "source_rider_category",
                  "source_rideable_type", "customer_id", "vehicle_id", "assignment_version"]
CONTEXT_SCHEMA_SPARK = StructType([
    StructField("source_ride_id", StringType()),
    StructField("source_file", StringType()),
    StructField("source_rider_category", StringType()),
    StructField("source_rideable_type", StringType()),
    StructField("customer_id", StringType()),
    StructField("vehicle_id", StringType()),
    StructField("assignment_version", StringType())
])

def _run_bronze_processing(
    pipeline_run_id,
    raw_file,
    bronze_output_path,
    schema,
    spark_schema,
    dataset_name
):
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName(f"MoveX-Bronze-{dataset_name}")
        .getOrCreate()
    )

    try:
        file_status, inspect_stat = inspect_csv(
            raw_file, schema
        )

        if file_status != "PASSED":
            raise ValueError(
                f"{dataset_name} file validation failed: {inspect_stat}"
            )

        load_parquet(
            spark,
            raw_file,
            bronze_output_path,
            spark_schema,
            pipeline_run_id
        )

    finally:
        spark.stop()

#Trip file
def run_bronze_trips_processing(
    pipeline_run_id, raw_trip_file, bronze_file_path
):
    _run_bronze_processing(
        pipeline_run_id,
        raw_trip_file,
        f"{bronze_file_path}/trips",
        TRIP_SCHEMA,
        TRIP_SCHEMA_SPARK,
        "Trips"
    )


#Customer file
def run_bronze_customer_processing(
    pipeline_run_id, raw_customer_file, bronze_file_path
):
    _run_bronze_processing(
        pipeline_run_id,
        raw_customer_file,
        f"{bronze_file_path}/customer",
        CUST_SCHEMA,
        CUST_SCHEMA_SPARK,
        "Customers"
    )

#Vehicle file
def run_bronze_vehicle_processing(
    pipeline_run_id, raw_vehicle_file, bronze_file_path
):
    _run_bronze_processing(
        pipeline_run_id,
        raw_vehicle_file,
        f"{bronze_file_path}/vehicle",
        VEHICLE_SCHEMA,
        VEHICLE_SCHEMA_SPARK,
        "Vehicle"
    )

#context file
def run_bronze_context_processing(
    pipeline_run_id, raw_context_file, bronze_file_path
):
    _run_bronze_processing(
        pipeline_run_id,
        raw_context_file,
        f"{bronze_file_path}/context",
        CONTEXT_SCHEMA,
        CONTEXT_SCHEMA_SPARK,
        "Context"
    )

def main():

    parser = argparse.ArgumentParser(
        description="MoveX Bronze Ingestion"
    )

    parser.add_argument(
        "--dataset",
        required=True,
        choices=["trips", "customers", "vehicles", "context"]
    )

    parser.add_argument(
        "--pipeline-run-id",
        required=True,
        type=str
    )

    parser.add_argument(
        "--raw-file",
        required=True
    )

    parser.add_argument(
        "--bronze-path",
        required=True
    )

    args = parser.parse_args()

    processing_jobs = {
        "trips": run_bronze_trips_processing,
        "customers": run_bronze_customer_processing,
        "vehicles": run_bronze_vehicle_processing,
        "context": run_bronze_context_processing
    }

    processing_function = processing_jobs[args.dataset]

    processing_function(
        args.pipeline_run_id,
        args.raw_file,
        args.bronze_path
    )


if __name__ == "__main__":
    main()