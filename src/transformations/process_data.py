import argparse
import json
from pyspark.sql import SparkSession
from .validation import validate_trips, validate_customers, validate_vehicles, validate_context
from .transformation import transform_trips, transform_customers, transform_vehicles
from .read_data import read_trips, read_customer, read_vehicle, read_context
from .load_silver import load_parquet

#Process customer data
def run_silver_customer_processing(
    pipeline_run_id, bronze_file_path, silver_accepted_path, silver_rejected_path
):
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MoveX-Silver-Customer")
        .getOrCreate()
    )
    try:
        customer_df = read_customer(spark, bronze_file_path+"customer")
        customer_clean_df, customer_rejected_df, customer_warning_df = validate_customers(customer_df)

        metrics = {
            "input_record_count": customer_df.count(),
            "valid_record_count": customer_clean_df.count(),
            "warning_record_count": customer_warning_df.count(),
            "rejected_record_count": customer_rejected_df.count()
        }

        print(f"Silver metrics for customers: {metrics}")

        customer_accepted_df = customer_clean_df.unionByName(customer_warning_df)

        customer_silver_df = transform_customers(customer_accepted_df)

        load_parquet(bronze_file_path+"customer", silver_accepted_path+"customers",pipeline_run_id,customer_silver_df)
        load_parquet(bronze_file_path+"customer", silver_rejected_path+"customers",pipeline_run_id,customer_rejected_df)
        return metrics
    finally:
        spark.stop()

#Process vehicle data
def run_silver_vehicle_processing(
    pipeline_run_id, bronze_file_path, silver_accepted_path, silver_rejected_path
):
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MoveX-Silver-Vehicle")
        .getOrCreate()
    )
    try:
        vehicle_df = read_vehicle(spark, bronze_file_path+"vehicle")
        vehicle_clean_df, vehicle_rejected_df, vehicle_warning_df = validate_vehicles(vehicle_df)

        metrics = {
            "input_record_count": vehicle_df.count(),
            "valid_record_count": vehicle_clean_df.count(),
            "warning_record_count": vehicle_warning_df.count(),
            "rejected_record_count": vehicle_rejected_df.count()
        }

        print(f"Silver metrics for vehicles: {metrics}")

        vehicle_accepted_df = vehicle_clean_df.unionByName(vehicle_warning_df)

        vehicle_silver_df = transform_vehicles(vehicle_accepted_df)

        load_parquet(bronze_file_path+"vehicle", silver_accepted_path+"vehicles",pipeline_run_id,vehicle_silver_df)
        load_parquet(bronze_file_path+"vehicle", silver_rejected_path+"vehicles",pipeline_run_id,vehicle_rejected_df)
        return metrics
    finally:
        spark.stop()

#Process trips data
def run_silver_trips_processing(
    pipeline_run_id, bronze_file_path, silver_accepted_path, silver_rejected_path
):
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MoveX-Silver-Trips")
        .getOrCreate()
    )
    try:
        trip_df = read_trips(spark, bronze_file_path+"trips")
        trip_clean_df, trip_rejected_df, trip_warning_df = validate_trips(trip_df)

        metrics = {
            "input_record_count": trip_df.count(),
            "valid_record_count": trip_clean_df.count(),
            "warning_record_count": trip_warning_df.count(),
            "rejected_record_count": trip_rejected_df.count()
        }

        print(f"Silver metrics for trips: {metrics}")

        trip_accepted_df = trip_clean_df.unionByName(trip_warning_df)

        trip_silver_df = transform_trips(trip_accepted_df)

        load_parquet(bronze_file_path+"trips", silver_accepted_path+"trips",pipeline_run_id,trip_silver_df)
        load_parquet(bronze_file_path+"trips", silver_rejected_path+"trips",pipeline_run_id,trip_rejected_df)
        return metrics
    finally:
        spark.stop()

#Process context data
def run_silver_context_processing(
    pipeline_run_id, bronze_file_path, silver_accepted_path, silver_rejected_path
):
    spark = (
        SparkSession.builder
        .master("local[2]")
        .appName("MoveX-Silver-Context")
        .getOrCreate()
    )
    try:
        context_df = read_context(spark, bronze_file_path+"context")
        context_clean_df, context_rejected_df = validate_context(context_df)

        metrics = {
            "input_record_count": context_df.count(),
            "valid_record_count": context_clean_df.count(),
            "warning_record_count": 0,
            "rejected_record_count": context_rejected_df.count()
        }

        print(f"Silver metrics for context: {metrics}")

        load_parquet(bronze_file_path+"context", silver_accepted_path+"context",pipeline_run_id,context_clean_df)
        load_parquet(bronze_file_path+"context", silver_rejected_path+"context",pipeline_run_id,context_rejected_df)
        return metrics
    finally:
        spark.stop()

def main():

    parser = argparse.ArgumentParser(
        description="MoveX Silver Ingestion"
    )

    parser.add_argument(
        "--dataset",
        required=True,
        choices=["customers", "vehicles", "trips", "contexts"]
    )

    parser.add_argument(
        "--pipeline-run-id",
        required=True,
        type=str
    )

    parser.add_argument(
        "--bronze-path",
        required=True
    )

    parser.add_argument(
        "--silver-accepted-path",
        required=True
    )

    parser.add_argument(
        "--silver-rejected-path",
        required=True
    )

    args = parser.parse_args()

    processing_jobs = {
        "customers": run_silver_customer_processing,
        "vehicles": run_silver_vehicle_processing,
        "trips": run_silver_trips_processing,
        "contexts": run_silver_context_processing
    }

    processing_function = processing_jobs[args.dataset]

    metrics = processing_function(
        args.pipeline_run_id,
        args.bronze_path,
        args.silver_accepted_path,
        args.silver_rejected_path
    )

    print(json.dumps(metrics), flush=True)


if __name__ == "__main__":
    main()