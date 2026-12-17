from pyspark.sql import functions as F

def transform_trips(accepted_df):
    print("Accepted Count: ", accepted_df.count())

    #standardize the fields.
    accepted_df = (accepted_df.withColumns({"rideable_type": F.lower(F.regexp_replace(F.trim(F.col("rideable_type")), r"([a-z0-9])([A-Z])", r"$1_$2")),
                                            "member_casual": F.lower(F.trim(F.col("member_casual"))),
                                            "start_station_name": F.initcap(F.trim(F.col("start_station_name"))),
                                            "end_station_name": F.initcap(F.trim(F.col("end_station_name")))}))
    #Add trip duration minutes
    accepted_df = accepted_df.withColumn("trip_duration_minutes", F.col("trip_duration_seconds")/60)

    #Add shortest distance
    accepted_df = (accepted_df.withColumn("distance_km",
                                          2*6371*F.asin(F.sqrt(
                                          F.pow(F.sin((F.radians(F.col("end_lat"))-F.radians(F.col("start_lat")))/2),2)+
                                          F.cos(F.radians(F.col("start_lat")))*F.cos(F.radians(F.col("end_lat")))*
                                          F.pow(F.sin((F.radians(F.col("end_lng"))-F.radians(F.col("start_lng")))/2),2)))
                                          ))

    #Check if round trip
    accepted_df = (accepted_df.withColumn("is_round_trip", F.when((F.col("start_station_id").isNull()) | (F.col("end_station_id").isNull()), None).otherwise(F.when(F.col("start_station_id") == F.col("end_station_id"), 1).otherwise(0))))

    accepted_df = accepted_df.drop("has_missing_essential_fields", "has_missing_end_station", "has_duplicate_trip_id", "missing_start_coordinates",
                                   "missing_end_coordinates", "invalid_start_coordinates", "invalid_end_coordinates", "invalid_duration", "long_trip",
                                   "incomplete_station", "invalid_start_time", "invalid_end_time")

    return accepted_df

def transform_customers(accepted_df):
    print("Accepted Count: ", accepted_df.count())

    #standardize the fields.
    accepted_df = (accepted_df.withColumns({"first_name": F.initcap(F.trim(F.col("first_name"))),
                                            "last_name": F.initcap(F.trim(F.col("last_name"))),
                                            "phone": F.translate(F.col("phone"), "- ", ""),
                                            "membership_type": F.lower(F.regexp_replace(F.trim(F.col("membership_type")), r"([a-z0-9])([A-Z])", r"$1_$2")),
                                            "account_status": F.lower(F.trim(F.col("account_status"))),
                                            "home_city": F.initcap(F.trim(F.col("home_city")))}))

    accepted_df = accepted_df.drop("has_missing_essential_fields", "has_duplicate_customer_id", "has_name_missing", "invalid_email",
                                   "invalid_date_of_birth", "invalid_signup_date", "invalid_created_at_date", "invalid_updated_at_date")
    return accepted_df

def transform_vehicles(accepted_df):
    print("Accepted Count: ", accepted_df.count())

    #standardize the fields.
    accepted_df = (accepted_df.withColumns({"vehicle_type": F.lower(F.regexp_replace(F.trim(F.col("vehicle_type")), r"([a-z0-9])([A-Z])", r"$1_$2")),
                                            "fuel_type": F.lower(F.regexp_replace(F.trim(F.col("fuel_type")), r"([a-z0-9])([A-Z])", r"$1_$2")),
                                            "vehicle_status": F.lower(F.regexp_replace(F.trim(F.col("vehicle_status")), r"([a-z0-9])([A-Z])", r"$1_$2")),
                                            "deployment_city": F.initcap(F.trim(F.col("deployment_city")))}))

    accepted_df = accepted_df.drop("has_missing_essential_fields", "has_duplicate_vehicle_id", "invalid_manufacture_year",
                                   "invalid_commissioned_date", "invalid_created_at_date", "invalid_updated_at_date")
    return accepted_df