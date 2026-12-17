from pyspark.sql import functions as F
from pyspark.sql import Window

def validate_trips(trip_df):
    print("Initial count: ", trip_df.count())
    validated_df = (trip_df.
                      withColumn("trip_duration_seconds", F.col("ended_at").cast("long") - F.col("started_at").cast("long"))
                    .withColumns({"has_missing_end_station": F.col("end_station_id").isNull(),
                                   "has_missing_essential_fields": F.when((F.col("ride_id").isNull()) | (F.trim(F.col("ride_id")) == "") | (F.trim(F.col("rideable_type")).isNull()) | (F.trim(F.col("rideable_type")) == "") | (F.trim(F.col("member_casual")).isNull()) | (F.trim(F.col("member_casual")) == "") | (F.col("started_at").isNull()) | (F.col("ended_at").isNull()), True).otherwise(False),
                                   "has_duplicate_trip_id": F.count("*").over(Window.partitionBy("ride_id")) > 1,
                                   "missing_start_coordinates": F.when(F.col("start_lat").isNull() | F.col("start_lng").isNull(), True).otherwise(False),
                                   "missing_end_coordinates": F.when(F.col("end_lat").isNull() | F.col("end_lng").isNull(), True).otherwise(False),
                                   "invalid_start_coordinates": F.when((F.col("start_lat") < -90) | (F.col("start_lat") > 90) | (F.col("start_lng") < -180) | (F.col("start_lng") > 180) , True).otherwise(False),
                                   "invalid_end_coordinates": F.when((F.col("end_lat") < -90) | (F.col("end_lat") > 90) | (F.col("end_lng") < -180) | (F.col("end_lng") > 180) , True).otherwise(False),
                                   "invalid_duration": (F.col("trip_duration_seconds") < 0),
                                   "long_trip": F.col("trip_duration_seconds")>=86400,
                                   "incomplete_station": F.when((F.col("start_station_name").isNull()) | (F.trim(F.col("start_station_name")) == "") | (F.col("start_station_id").isNull()) | (F.trim(F.col("start_station_id")) == "") | (F.col("end_station_name").isNull()) | (F.trim(F.col("end_station_name")) == "") | (F.col("end_station_id").isNull()) | (F.trim(F.col("end_station_id")) == ""), True).otherwise(False),
                                   "invalid_start_time": (F.col("started_at") > F.current_timestamp()),
                                   "invalid_end_time": (F.col("ended_at") > F.current_timestamp())}))

    validated_df = validated_df.withColumn("dq_status", F.when((F.col("invalid_duration") == False) & (F.col("has_missing_essential_fields") == False) &
                                                               (F.col("incomplete_station") == False) & (F.col("long_trip") == False) &
                                                               (F.col("has_duplicate_trip_id") == False) & (F.col("invalid_start_coordinates") == False) &
                                                               (F.col("invalid_end_coordinates") == False) & (F.col("missing_start_coordinates") == False) &
                                                               (F.col("missing_end_coordinates") == False) & (F.col("invalid_start_time") == False) &
                                                               (F.col("invalid_end_time") == False), "CLEAN").otherwise(
                                                                   F.when((F.col("invalid_duration") == True) | (F.col("has_missing_essential_fields") == True) |
                                                                          (F.col("has_duplicate_trip_id") == True) | (F.col("invalid_start_coordinates") == True) |
                                                                          (F.col("invalid_end_coordinates") == True) | (F.col("invalid_start_time") == True) |
                                                                          (F.col("invalid_end_time") == True) | (F.col("incomplete_station") == True), "REJECTED").otherwise(
                                                                              F.when((F.col("long_trip") == True) | (F.col("missing_start_coordinates") == True) |
                                                                                     (F.col("missing_end_coordinates") == True), "WARNING"))
                                                               ))

    validated_df = validated_df.withColumn("dq_reason", F.array(F.when(F.col("has_duplicate_trip_id"), "Duplicate trip_id"),
                                                                F.when(F.col("has_missing_essential_fields"), "Has missing essential fields"),
                                                                F.when(F.col("invalid_duration"),"Invalid duration"),
                                                                F.when(F.col("invalid_start_coordinates"),"Invalid start coordinates"),
                                                                F.when(F.col("invalid_end_coordinates"),"Invalid end coordinates"),
                                                                F.when(F.col("incomplete_station"),"Incomplete station"),
                                                                F.when(F.col("long_trip"),"Long trip"),
                                                                F.when(F.col("missing_start_coordinates"),"Missing start coordinates"),
                                                                F.when(F.col("missing_end_coordinates"),"Missing end coordinates")
                                                                ))
    validated_df = validated_df.withColumn("dq_reason", F.filter("dq_reason", lambda x : (x.isNotNull())))

    clean_df = validated_df.where(F.col("dq_status") == "CLEAN")
    rejected_df = validated_df.where(F.col("dq_status") == "REJECTED")
    warning_df = validated_df.where(F.col("dq_status") == "WARNING")

    return clean_df, rejected_df, warning_df

def validate_customers(customer_df):

    print("Initial count: ", customer_df.count())

    validated_df = customer_df.withColumns({"has_missing_essential_fields": F.when((F.col("customer_id").isNull()) | (F.trim(F.col("customer_id")) == "") | (F.col("signup_date").isNull()) | (F.col("membership_type").isNull()) | (F.trim(F.col("membership_type")) == "") | (F.trim(F.col("account_status")) == "") | (F.col("account_status").isNull()), True).otherwise(False),
                                            "has_duplicate_customer_id": F.count("*").over(Window.partitionBy("customer_id")) > 1,
                                            "has_name_missing": F.when(((F.col("first_name").isNull()) | (F.trim(F.col("first_name")) == "")) & ((F.col("last_name").isNull()) | (F.trim(F.col("last_name")) == "")), True).otherwise(False),
                                            "invalid_email": F.when(((F.col("email").isNull()) | (F.trim(F.col("email")) == "")) | (~F.col("email").rlike(r"^[a-zA-Z0-9._%+-]+@[a-zA-Z0-9.-]+\.[a-zA-Z]{2,}$")), True).otherwise(False),
                                            "invalid_date_of_birth": F.when((F.col("date_of_birth").isNull()) | ((F.col("date_of_birth")) >= F.curdate()), True).otherwise(False),
                                            "invalid_signup_date": F.when((F.col("signup_date").isNull()) | ((F.col("signup_date")) >= F.curdate()) | ((F.col("date_of_birth").isNotNull()) & (F.col("date_of_birth") >= F.col("signup_date"))) , True).otherwise(False),
                                            "invalid_created_at_date": F.when((F.col("created_at").isNull()) | ((F.col("created_at")) >= F.curdate()) | ((F.col("date_of_birth").isNotNull()) & (F.col("date_of_birth") >= F.col("created_at"))) , True).otherwise(False),
                                            "invalid_updated_at_date": F.when((F.col("updated_at").isNull())  | ((F.col("updated_at")) >= F.current_timestamp()) | ((F.col("date_of_birth").isNotNull()) & (F.col("date_of_birth") >= F.col("updated_at"))) , True).otherwise(False)})

    validated_df = validated_df.withColumn("dq_status", F.when((F.col("has_missing_essential_fields") == False) & (F.col("has_duplicate_customer_id") == False) &
                                                               (F.col("has_name_missing") == False) & (F.col("invalid_email") == False) &
                                                               (F.col("invalid_date_of_birth") == False) & (F.col("invalid_signup_date") == False) &
                                                               (F.col("invalid_created_at_date") == False) & (F.col("invalid_updated_at_date") == False), "CLEAN").otherwise(
                                                                   F.when((F.col("has_missing_essential_fields") == True) | (F.col("has_duplicate_customer_id") == True) |
                                                                          (F.col("has_name_missing") == True) | (F.col("invalid_signup_date") == True), "REJECTED").otherwise(
                                                                               F.when((F.col("invalid_email") == True) | (F.col("invalid_date_of_birth") == True) |
                                                                                      (F.col("invalid_created_at_date") == True) | (F.col("invalid_updated_at_date") == True), "WARNING"))
                                                               ))

    validated_df = validated_df.withColumn("dq_reason", F.array(F.when(F.col("has_duplicate_customer_id"), "Duplicate customer_id"),
                                                                F.when(F.col("has_missing_essential_fields"), "Has missing essential fields"),
                                                                F.when(F.col("has_name_missing"),"Missing name"),
                                                                F.when(F.col("invalid_email"),"Invalid email"),
                                                                F.when(F.col("invalid_date_of_birth"),"Invalid date of birth"),
                                                                F.when(F.col("invalid_signup_date"),"Invalid Signup date"),
                                                                F.when(F.col("invalid_created_at_date"),"Invalid created at date"),
                                                                F.when(F.col("invalid_updated_at_date"),"Invalid updated at date")
                                                                ))
    validated_df = validated_df.withColumn("dq_reason", F.filter("dq_reason", lambda x : (x.isNotNull())))

    clean_df = validated_df.where(F.col("dq_status") == "CLEAN")
    rejected_df = validated_df.where(F.col("dq_status") == "REJECTED")
    warning_df = validated_df.where(F.col("dq_status") == "WARNING")

    return clean_df, rejected_df, warning_df

def validate_vehicles(vehicle_df):

    print("Initial count: ", vehicle_df.count())

    validated_df = vehicle_df.withColumns({"has_missing_essential_fields": F.when((F.col("vehicle_id").isNull()) | (F.trim(F.col("vehicle_id")) == "") | (F.col("registration_number").isNull()) | (F.trim(F.col("registration_number")) == "") | (F.col("vehicle_type").isNull()) | (F.trim(F.col("vehicle_type")) == "") |
                                                                                  (F.col("manufacturer").isNull()) | (F.trim(F.col("manufacturer")) == "") | (F.col("model").isNull()) | (F.trim(F.col("model")) == "") | (F.col("manufacture_year").isNull()) | (F.col("fuel_type").isNull()) | (F.trim(F.col("fuel_type")) == "") |
                                                                                  (F.trim(F.col("vehicle_status")) == "") | (F.col("vehicle_status").isNull()) | (F.trim(F.col("deployment_city")) == "") | (F.col("deployment_city").isNull()) | (F.col("commissioned_date").isNull()), True).otherwise(False),
                                            "has_duplicate_vehicle_id": F.count("*").over(Window.partitionBy("vehicle_id")) > 1,
                                            "invalid_manufacture_year": F.when((F.length(F.col("manufacture_year").cast("string")) > 4 ), True).otherwise(False),
                                            "invalid_commissioned_date": F.when((F.col("commissioned_date").isNull()) | (F.year(F.col("commissioned_date")) < F.col("manufacture_year"))  , True).otherwise(False),
                                            "invalid_created_at_date": F.when((F.col("created_at").isNull()) | ((F.col("created_at")) >= F.curdate()) | ((F.col("commissioned_date").isNotNull()) & (F.col("commissioned_date") > F.col("created_at"))) , True).otherwise(False),
                                            "invalid_updated_at_date": F.when((F.col("updated_at").isNull())  | ((F.col("updated_at")) >= F.current_timestamp()) | ((F.col("commissioned_date").isNotNull()) & (F.col("commissioned_date") > F.col("updated_at"))) , True).otherwise(False)})

    validated_df = validated_df.withColumn("dq_status", F.when((F.col("has_missing_essential_fields") == False) & (F.col("has_duplicate_vehicle_id") == False) &
                                                               (F.col("invalid_manufacture_year") == False) & (F.col("invalid_commissioned_date") == False) &
                                                               (F.col("invalid_created_at_date") == False) & (F.col("invalid_updated_at_date") == False), "CLEAN").otherwise(
                                                                   F.when((F.col("has_missing_essential_fields") == True) | (F.col("has_duplicate_vehicle_id") == True) |
                                                                          (F.col("invalid_manufacture_year") == True) | (F.col("invalid_commissioned_date") == True), "REJECTED").otherwise(
                                                                               F.when((F.col("invalid_created_at_date") == True) | (F.col("invalid_updated_at_date") == True), "WARNING"))
                                                               ))

    validated_df = validated_df.withColumn("dq_reason", F.array(F.when(F.col("has_duplicate_vehicle_id"), "Duplicate vehicle_id"),
                                                                F.when(F.col("has_missing_essential_fields"), "Has missing essential fields"),
                                                                F.when(F.col("invalid_manufacture_year"),"Invalid manufacturing year"),
                                                                F.when(F.col("invalid_commissioned_date"),"Invalid commissioned date"),
                                                                F.when(F.col("invalid_created_at_date"),"Invalid created at date"),
                                                                F.when(F.col("invalid_updated_at_date"),"Invalid updated at date")
                                                                ))
    validated_df = validated_df.withColumn("dq_reason", F.filter("dq_reason", lambda x : (x.isNotNull())))

    clean_df = validated_df.where(F.col("dq_status") == "CLEAN")
    rejected_df = validated_df.where(F.col("dq_status") == "REJECTED")
    warning_df = validated_df.where(F.col("dq_status") == "WARNING")

    rejected_df.select(F.col("dq_reason")).where(F.col("dq_status") == "REJECTED").distinct().show()
    rejected_df.select(F.col("commissioned_date"), F.col("manufacture_year")).where(F.col("invalid_commissioned_date") == True).show(10)


    return clean_df, rejected_df, warning_df

def validate_context(context_df):

    print("Initial count: ", context_df.count())

    validated_df = context_df.withColumn("has_missing_essential_fields", F.when((F.col("source_ride_id").isNull()) | (F.trim(F.col("source_ride_id")) == "") | (F.col("source_file").isNull()) | (F.trim(F.col("source_file")) == "") | (F.col("source_rider_category").isNull()) | (F.trim(F.col("source_rider_category")) == "") |
                                                                                (F.col("source_rideable_type").isNull()) | (F.trim(F.col("source_rideable_type")) == "") | (F.col("customer_id").isNull()) | (F.trim(F.col("customer_id")) == "") | (F.col("vehicle_id").isNull()) | (F.trim(F.col("vehicle_id")) == "") |
                                                                                (F.trim(F.col("assignment_version")) == "") | (F.col("assignment_version").isNull()), True).otherwise(False)
                                        )

    validated_df = validated_df.withColumn("dq_status", F.when((F.col("has_missing_essential_fields") == False), "CLEAN").otherwise("REJECTED"))

    validated_df = validated_df.withColumn("dq_reason", F.array(F.when(F.col("has_missing_essential_fields"), "Has missing essential fields")))
    validated_df = validated_df.withColumn("dq_reason", F.filter("dq_reason", lambda x : (x.isNotNull())))

    clean_df = validated_df.where(F.col("dq_status") == "CLEAN")
    rejected_df = validated_df.where(F.col("dq_status") == "REJECTED")

    clean_df = clean_df.drop("has_missing_essential_fields")

    print("Accepted count:  ",clean_df.count())

    clean_df.printSchema()

    return clean_df, rejected_df
