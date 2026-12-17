from pyspark.sql import functions as F

def read_trips (spark, trip_bronze_path):
    trip_df = spark.read.parquet(trip_bronze_path)

    #Datatype validation & transformations
    trip_df = trip_df.withColumns({"started_at": F.try_to_timestamp("started_at"),
                                   "ended_at": F.try_to_timestamp("ended_at"),
                                   "start_lat": F.col("start_lat").cast("decimal(23,20)"),
                                   "start_lng": F.col("start_lng").cast("decimal(23,20)"),
                                   "end_lat": F.col("end_lat").cast("decimal(23,20)"),
                                   "end_lng": F.col("end_lng").cast("decimal(23,20)"),
                                   "pipeline_run_id": F.col("pipeline_run_id").cast("int"),
                                   "ingested_at": F.try_to_timestamp("ingested_at")
                                   })
    return trip_df

def read_customer (spark, customer_bronze_path):
    customer_df = spark.read.parquet(customer_bronze_path)

    #Datatype validation & transformations
    customer_df = customer_df.withColumns({"date_of_birth": F.expr("try_to_date(date_of_birth, 'dd-MM-yy')"),
                                           "signup_date": F.expr("try_to_date(signup_date, 'dd-MM-yy')"),
                                           "created_at": F.expr("try_to_date(created_at, 'dd-MM-yy')"),
                                           "updated_at": F.expr("try_to_timestamp(updated_at, 'dd-MM-yy HH:mm')"),
                                           "pipeline_run_id": F.col("pipeline_run_id").cast("integer"),
                                           "ingested_at": F.expr("try_to_timestamp(ingested_at)")
                                           })
    customer_df = customer_df.withColumn("date_of_birth",
                                         F.when(F.col("date_of_birth") > F.current_date(), F.add_months(F.col("date_of_birth"), -1200))
                                          .otherwise(F.col("date_of_birth")))
    return customer_df

def read_vehicle (spark, vehicle_bronze_path):
    vehicle_df = spark.read.parquet(vehicle_bronze_path)

    #Datatype validation & transformations
    vehicle_df = vehicle_df.withColumns({"manufacture_year": F.col("manufacture_year").cast("int"),
                                         "commissioned_date": F.expr("try_to_date(commissioned_date, 'yyyy-MM-dd')"),
                                         "retired_date": F.expr("try_to_date(retired_date, 'yyyy-MM-dd')"),
                                         "created_at": F.expr("try_to_date(created_at, 'yyyy-MM-dd')"),
                                         "updated_at": F.try_to_timestamp(F.col("updated_at")),
                                         "pipeline_run_id": F.col("pipeline_run_id").cast("integer"),
                                         "ingested_at": F.try_to_timestamp(F.col("ingested_at"))})
    return vehicle_df

def read_context (spark, context_bronze_path):
    context_df = spark.read.parquet(context_bronze_path)

    #Datatype validation & transformations
    context_df = context_df.withColumns({"pipeline_run_id": F.col("pipeline_run_id").cast("integer"),
                                         "ingested_at": F.try_to_timestamp(F.col("ingested_at"))})
    return context_df