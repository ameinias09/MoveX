import pyspark.sql.functions as F
#from pyspark.sql.window import Window

def sync_customer(accepted_df):
    print("Customers post transformations: ")
    accepted_df = accepted_df.select(F.col("customer_id"), F.col("first_name"), F.col("last_name"), F.col("email"),
                                     F.col("phone"), F.col("date_of_birth"), F.col("membership_type"), F.col("account_status"), F.col("home_city"),
                                     F.to_timestamp(F.col("signup_date")).alias("effective_from"), F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("effective_to"), F.lit(True).alias("is_current"),
                                     F.current_timestamp().alias("created_at"), F.current_timestamp().alias("updated_at"))

    accepted_df.printSchema()
    return accepted_df

def sync_vehicle(accepted_df):
    print("Vehicles post transformations: ")
    accepted_df = accepted_df.select(F.col("vehicle_id"), F.col("registration_number"), F.col("vehicle_type"), F.col("manufacturer"),
                                     F.col("model"), F.col("manufacture_year"), F.col("fuel_type"), F.col("vehicle_status"), F.col("deployment_city"),
                                     F.col("commissioned_date"), F.col("retired_date"), F.to_timestamp(F.col("commissioned_date")).alias("effective_from"),
                                     F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("effective_to"), F.lit(True).alias("is_current"))

    accepted_df.printSchema()
    return accepted_df

def sync_location(accepted_df):
    print("Location post transformations: ")
    accepted_df.show(5)
    #start_window_spec = Window.partitionBy("start_station_id")
    #end_window_spec = Window.partitionBy("end_station_id")
    min_trip_date = accepted_df.select(F.min("started_at").alias("min_trip_date")).first()["min_trip_date"]
    start_location_df = accepted_df.select(F.col("start_station_id").alias("station_id"), F.col("start_station_name").alias("station_name"),
                                     F.col("start_lat").alias("latitude"), F.col("start_lng").alias("longitude"),
                                     F.lit(min_trip_date).alias("effective_from"), F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("effective_to"),
                                     F.lit(True).alias("is_current"))

    end_location_df = accepted_df.select(F.col("end_station_id").alias("station_id"), F.col("end_station_name").alias("station_name"),
                                         F.col("end_lat").alias("latitude"), F.col("end_lng").alias("longitude"),
                                         F.lit(min_trip_date).alias("effective_from"), F.to_timestamp(F.lit("9999-12-31 23:59:59")).alias("effective_to"),
                                         F.lit(True).alias("is_current"))

    gold_location_df = start_location_df.unionByName(end_location_df).distinct()
    gold_location_df = (
        gold_location_df
        .withColumn(
            "latitude",
            F.col("latitude").cast("decimal(23,20)")
        )
        .withColumn(
            "longitude",
            F.col("longitude").cast("decimal(23,20)")
        )
    )
    gold_location_df.printSchema()
    return gold_location_df

def sync_date(accepted_df):
    print("Date post transformations: ")
    date_df = accepted_df.select(F.date_format(F.col("started_at"), "yyyyMMdd").cast("int").alias("date_key"),
                                 F.try_to_date(F.col("started_at")).alias("full_date"))
    date_df = date_df.dropna().distinct()
    date_df.printSchema()
    return date_df

def sync_context(accepted_df, trips_df):
    print("Context post transformations: ")
    accepted_df = accepted_df.select(F.col("source_ride_id").alias("ride_id"), F.col("customer_id").alias("customer_id"),
                                   F.col("vehicle_id").alias("vehicle_id"))
    trips_df = trips_df.select(F.col("ride_id").alias("ride_id"), F.col("start_station_id").alias("start_station_id"),
                               F.col("end_station_id").alias("end_station_id"))
    context_df = accepted_df.join(
        trips_df,
        on="ride_id",
        how="inner"
    )
    context_df.printSchema()
    return context_df

def sync_trips(context_mapping_df, trips_df):
    print("Trips post transformations: ")
    mapped_trip_df = context_mapping_df.join(
        trips_df,
        on="ride_id",
        how="inner"
    )
    gold_trips_df = mapped_trip_df.select(F.col("ride_id").alias("source_ride_id"), F.col("customer_key"), F.col("vehicle_key"),
                                     F.col("start_location_key"), F.col("end_location_key"), F.date_format(F.col("started_at"), "yyyyMMdd").cast("int").alias("date_key"),
                                     F.col("started_at"), F.col("ended_at"), F.col("trip_duration_minutes").alias("duration_minutes"),
                                     F.col("distance_km").alias("distance_km"), F.col("is_round_trip"))

    gold_trips_df.printSchema()
    return gold_trips_df