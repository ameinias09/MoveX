import argparse
import json
import os
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from datetime import datetime, timezone
from .read_silver import read_silver_files
from .integrate_to_warehouse import sync_customer, sync_vehicle, sync_location, sync_date, sync_context, sync_trips
from .scd2_actions import prepare_customer_scd2, prepare_vehicle_scd2, prepare_location_scd2, prepare_date_insert, prepare_context_mapping
from .load_staging_data import write_customer_stage, write_vehicle_stage, write_location_stage
from .load_warehouse import apply_customer_scd2, apply_vehicle_scd2, apply_location_scd2, write_date_dim, write_trip_fact


# UTC timestamp, made timezone-naive for PostgreSQL
# TIMESTAMP columns in the existing warehouse schema.
batch_effective_at = datetime.now(
    timezone.utc
).replace(tzinfo=None)

# --------------------------------------------------
# Load customer data into warehouse
# --------------------------------------------------
def run_gold_customer_loading(
    pipeline_run_id, silver_accepted_path, jdbc_url, jdbc_properties, db_config
):
    spark = SparkSession.builder \
                    .master("local[2]") \
                    .appName("MoveX-Gold-Customer") \
                    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4") \
                    .config("spark.driver.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .config("spark.executor.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .getOrCreate()
    try:
        accepted_customer_df = read_silver_files(spark,silver_accepted_path+"customers")

        gold_customer_df = sync_customer(accepted_customer_df)

        customer_stage_df = prepare_customer_scd2(
            spark=spark,
            gold_customer_df=gold_customer_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at
        )

        write_customer_stage(
            staging_df=customer_stage_df,
            spark=spark,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        load_result = apply_customer_scd2(
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at,
            db_config=db_config
        )

        print("Customer SCD2 load result:", load_result)
    finally:
        spark.stop()


# --------------------------------------------------
# Load vehicle data into warehouse
# --------------------------------------------------
def run_gold_vehicle_loading(
    pipeline_run_id, silver_accepted_path, jdbc_url, jdbc_properties, db_config
):
    spark = SparkSession.builder \
                    .master("local[2]") \
                    .appName("MoveX-Gold-Vehicle") \
                    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4") \
                    .config("spark.driver.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .config("spark.executor.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .getOrCreate()
    try:
        accepted_vehicle_df = read_silver_files(spark,silver_accepted_path+"vehicles")

        gold_vehicle_df = sync_vehicle(accepted_vehicle_df)

        vehicle_stage_df = prepare_vehicle_scd2(
            spark=spark,
            gold_vehicle_df=gold_vehicle_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at
        )

        write_vehicle_stage(
            staging_df=vehicle_stage_df,
            spark=spark,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        load_result = apply_vehicle_scd2(
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at,
            db_config=db_config
        )

        print("Vehicle SCD2 load result:", load_result)
    finally:
        spark.stop()

# --------------------------------------------------
# Load data extracted from Trips into warehouse
# --------------------------------------------------
def run_gold_trips_loading(
    pipeline_run_id, silver_accepted_path, jdbc_url, jdbc_properties, db_config
):
    spark = SparkSession.builder \
                    .master("local[2]") \
                    .appName("MoveX-Gold-Trips") \
                    .config("spark.jars.packages", "org.postgresql:postgresql:42.7.4") \
                    .config("spark.driver.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .config("spark.executor.extraJavaOptions", "-Duser.timezone=Asia/Kolkata") \
                    .getOrCreate()
    try:
        accepted_trips_df = read_silver_files(spark,silver_accepted_path+"trips")

        gold_location_df = sync_location(accepted_trips_df)

        location_stage_df = prepare_location_scd2(
            spark=spark,
            gold_location_df=gold_location_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at
        )

        write_location_stage(
            staging_df=location_stage_df,
            spark=spark,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        load_result = apply_location_scd2(
            pipeline_run_id=pipeline_run_id,
            batch_effective_at=batch_effective_at,
            db_config=db_config
        )

        print("Location SCD2 load result:", load_result)

        gold_date_df = sync_date(accepted_trips_df)
        new_date_df = prepare_date_insert(
            spark=spark,
            gold_date_df=gold_date_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        write_date_dim(
            date_df=new_date_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        accepted_context_df = read_silver_files(spark,silver_accepted_path+"context")
        duplicates = (
                accepted_trips_df
                .groupBy("ride_id")
                .count()
                .filter(F.col("count") > 1)
            )
        if duplicates.limit(1).count() > 0:
            raise ValueError("!!!!Duplicate ride_id found in Gold data!!!!")

        trips_date_df = accepted_trips_df.select(F.col("ride_id"), F.col("started_at").alias("start_effective_date"), F.col("ended_at").alias("end_effective_date"))
        context_df = sync_context(accepted_context_df,accepted_trips_df)
        context_df = context_df.join(trips_date_df, on="ride_id", how="inner")
        context_mapping_df = prepare_context_mapping(
            spark=spark,
            context_df=context_df,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )

        gold_trips_df = sync_trips(context_mapping_df, accepted_trips_df)

        write_trip_fact(
            trip_df=gold_trips_df,
            spark=spark,
            db_config=db_config,
            jdbc_url=jdbc_url,
            jdbc_properties=jdbc_properties,
            pipeline_run_id=pipeline_run_id
        )
    finally:
        spark.stop()

def get_database_config():

    host = os.environ["MOVEX_DB_HOST"]
    port = int(os.environ["MOVEX_DB_PORT"])
    database = os.environ["MOVEX_DB_NAME"]
    user = os.environ["MOVEX_DB_USER"]
    password = os.environ["MOVEX_DB_PASSWORD"]

    jdbc_url = f"jdbc:postgresql://{host}:{port}/{database}"

    jdbc_properties = {
        "user": user,
        "password": password,
        "driver": "org.postgresql.Driver"
    }

    db_config = {
        "host": host,
        "port": port,
        "dbname": database,
        "user": user,
        "password": password
    }

    return jdbc_url, jdbc_properties, db_config

def main():

    parser = argparse.ArgumentParser(
        description="MoveX Gold Loading"
    )

    parser.add_argument(
        "--dataset",
        required=True,
        choices=["customers", "vehicles", "trips"]
    )

    parser.add_argument(
        "--pipeline-run-id",
        required=True,
        type=str
    )

    parser.add_argument(
        "--silver-accepted-path",
        required=True
    )

    args = parser.parse_args()

    jdbc_url, jdbc_properties, db_config = get_database_config()

    processing_jobs = {
        "customers": run_gold_customer_loading,
        "vehicles": run_gold_vehicle_loading,
        "trips": run_gold_trips_loading
    }

    processing_function = processing_jobs[args.dataset]

    processing_function(
        args.pipeline_run_id,
        args.silver_accepted_path,
        jdbc_url,
        jdbc_properties,
        db_config
    )

if __name__ == "__main__":
    main()