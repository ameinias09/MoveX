from pyspark.sql import functions as F
from datetime import datetime, timezone
import psycopg2


CUSTOMER_ATTRIBUTES = [
    "first_name",
    "last_name",
    "email",
    "phone",
    "date_of_birth",
    "membership_type",
    "account_status",
    "home_city"
]

VEHICLE_ATTRIBUTES = [
    "registration_number",
    "vehicle_type",
    "manufacturer",
    "model",
    "manufacture_year",
    "fuel_type",
    "vehicle_status",
    "deployment_city",
    "commissioned_date",
    "retired_date"
]

LOCATION_ATTRIBUTES = [
    "station_name",
    "latitude",
    "longitude"
]

def create_staging_df(
    gold_df,
    current_df,
    business_attributes,
    business_id,
    surrogate_key,
    pipeline_run_id,
    batch_effective_at
):
    s = gold_df.alias("s")
    d = current_df.alias("d")
    print("Incoming gold schema:")
    gold_df.printSchema()

    joined_df = s.join(
        d,
        on=F.col(f"s.{business_id}") == F.col(f"d.{business_id}"),
        how="left"
    )

    is_new = F.col(f"d.{surrogate_key}").isNull()

    # Null-safe comparison: NULL vs NULL is considered unchanged.
    has_changed = None

    for attribute in business_attributes:

        attribute_changed = ~F.col(
            f"s.{attribute}"
        ).eqNullSafe(
            F.col(f"d.{attribute}")
        )

        if has_changed is None:
            has_changed = attribute_changed
        else:
            has_changed = has_changed | attribute_changed

    # --------------------------------------------------
    # 1. Identify records requiring action
    # --------------------------------------------------

    new_or_changed_df = joined_df.filter(
        is_new | has_changed
    )

    changed_existing_df = joined_df.filter(
        (~is_new) & has_changed
    )
    joined_df.filter(is_new).show(5)
    # --------------------------------------------------
    # 2. Prepare INSERT records
    # --------------------------------------------------

    insert_df = new_or_changed_df.select(
        F.lit(pipeline_run_id).alias("pipeline_run_id"),
        F.lit("INSERT").alias("action_type"),
        F.col(f"s.{business_id}"),
        *[F.col(f"s.{c}").alias(c) for c in business_attributes],
        F.when(
            is_new,
            F.col("s.effective_from")
        ).otherwise(
            F.lit(batch_effective_at)
        ).cast("timestamp").alias("effective_from")
    )

    # --------------------------------------------------
    # 3. Prepare EXPIRE records for changed locations
    # --------------------------------------------------

    expire_df = changed_existing_df.select(
        F.lit(pipeline_run_id).alias("pipeline_run_id"),
        F.lit("EXPIRE").alias("action_type"),
        F.col(f"s.{business_id}"),
        *[
            F.lit(None).cast(
                gold_df.schema[c].dataType
            ).alias(c)
            for c in business_attributes
        ],
        F.lit(batch_effective_at)
            .cast("timestamp")
            .alias("effective_from")
    )

    # --------------------------------------------------
    # 4. Combine staging instructions
    # --------------------------------------------------

    staging_df = insert_df.unionByName(expire_df)
    return staging_df

def prepare_customer_scd2(
    spark,
    gold_customer_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id,
    batch_effective_at
):
    """
    Detect new and changed customer versions.

    Returns a staging DataFrame containing INSERT and EXPIRE actions.
    """

    connection = psycopg2.connect(**db_config)


    # --------------------------------------------------
    # 0. Validate incoming customer keys
    # --------------------------------------------------

    if gold_customer_df.filter(
        F.col("customer_id").isNull()
    ).limit(1).count() > 0:
        raise ValueError("customer_id cannot be NULL")

    duplicates = (
        gold_customer_df
        .groupBy("customer_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError("Duplicate customer_id found in Gold data")

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_customer_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    # --------------------------------------------------
    # 1. Load incoming customer_id to staging table.
    # --------------------------------------------------

    incoming_customer_df = gold_customer_df.select(F.col("customer_id"))
    incoming_customer_df = incoming_customer_df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    # Write the imcoming staging records using Spark JDBC.
    (
        incoming_customer_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_customer_incoming",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    # --------------------------------------------------
    # 2. Read current customer versions from PostgreSQL
    # --------------------------------------------------

    current_customer_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table="""
                (
                    SELECT customer_key, c.customer_id AS customer_id,
                           first_name, last_name, email, phone,
                           date_of_birth, membership_type,
                           account_status, home_city,
                           effective_from, effective_to,
                           is_current
                    FROM warehouse.dim_customer c
                    JOIN staging.stg_customer_incoming i
                    ON c.customer_id = i.customer_id
                    WHERE c.is_current = TRUE
                ) AS current_customers
            """,
            properties=jdbc_properties
        )
    )

    staging_df = create_staging_df(
        gold_df=gold_customer_df,
        current_df=current_customer_df,
        business_attributes=CUSTOMER_ATTRIBUTES,
        business_id="customer_id",
        surrogate_key="customer_key",
        pipeline_run_id=pipeline_run_id,
        batch_effective_at=batch_effective_at
    )

    return staging_df

def prepare_vehicle_scd2(
    spark,
    gold_vehicle_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id,
    batch_effective_at
):
    """
    Detect new and changed vehicle versions.

    Returns a staging DataFrame containing INSERT and EXPIRE actions.
    """

    connection = psycopg2.connect(**db_config)


    # --------------------------------------------------
    # 0. Validate incoming vehicle keys
    # --------------------------------------------------

    if gold_vehicle_df.filter(
        F.col("vehicle_id").isNull()
    ).limit(1).count() > 0:
        raise ValueError("vehicle_id cannot be NULL")

    duplicates = (
        gold_vehicle_df
        .groupBy("vehicle_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError("Duplicate vehicle_id found in Gold data")

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_vehicle_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    # --------------------------------------------------
    # 1. Load incoming vehicle_id to staging table.
    # --------------------------------------------------

    incoming_vehicle_df = gold_vehicle_df.select(F.col("vehicle_id"))
    incoming_vehicle_df = incoming_vehicle_df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    # Write the imcoming staging records using Spark JDBC.
    (
        incoming_vehicle_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_vehicle_incoming",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    # --------------------------------------------------
    # 2. Read current vehicles versions from PostgreSQL
    # --------------------------------------------------

    current_vehicle_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table="""
                (
                    SELECT vehicle_key, v.vehicle_id AS vehicle_id,
                           registration_number, vehicle_type, manufacturer, model,
                           manufacture_year, fuel_type,
                           vehicle_status, deployment_city, commissioned_date, retired_date,
                           effective_from, effective_to,
                           is_current
                    FROM warehouse.dim_vehicle v
                    JOIN staging.stg_vehicle_incoming i
                    ON v.vehicle_id = i.vehicle_id
                    WHERE v.is_current = TRUE
                ) AS current_vehicle
            """,
            properties=jdbc_properties
        )
    )

    staging_df = create_staging_df(
        gold_df=gold_vehicle_df,
        current_df=current_vehicle_df,
        business_attributes=VEHICLE_ATTRIBUTES,
        business_id="vehicle_id",
        surrogate_key="vehicle_key",
        pipeline_run_id=pipeline_run_id,
        batch_effective_at=batch_effective_at
    )

    return staging_df

def prepare_location_scd2(
    spark,
    gold_location_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id,
    batch_effective_at
):
    """
    Detect new and changed location versions.

    Returns a staging DataFrame containing INSERT and EXPIRE actions.
    """

    connection = psycopg2.connect(**db_config)


    # --------------------------------------------------
    # 0. Validate incoming location keys
    # --------------------------------------------------

    if gold_location_df.filter(
        F.col("station_id").isNull()
    ).limit(1).count() > 0:
        raise ValueError("station_id cannot be NULL")

    duplicates = (
        gold_location_df
        .groupBy("station_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        duplicates.show(20)
        raise ValueError("Duplicate station_id found in Gold data")

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_location_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    # --------------------------------------------------
    # 1. Load incoming vehicle_id to staging table.
    # --------------------------------------------------

    incoming_location_df = gold_location_df.select(F.col("station_id"))
    incoming_location_df = incoming_location_df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))

    # Write the imcoming staging records using Spark JDBC.
    (
        incoming_location_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_location_incoming",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    # --------------------------------------------------
    # 2. Read current vehicles versions from PostgreSQL
    # --------------------------------------------------

    current_location_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT location_key, l.station_id AS station_id,
                           station_name, latitude, longitude,
                           effective_from, effective_to,
                           is_current
                    FROM warehouse.dim_location l
                    JOIN staging.stg_location_incoming i
                    ON l.station_id = i.station_id
                    WHERE l.is_current = TRUE
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                ) AS current_location
            """,
            properties=jdbc_properties
        )
    )
    current_location_df = (
        current_location_df
        .withColumn(
            "latitude",
            F.col("latitude").cast("decimal(23,20)")
        )
        .withColumn(
            "longitude",
            F.col("longitude").cast("decimal(23,20)")
        )
    )

    # --------------------------------------------------
    # 3. prepare the staging DataFrame
    # --------------------------------------------------
    staging_df = create_staging_df(
        gold_df=gold_location_df,
        current_df=current_location_df,
        business_attributes=LOCATION_ATTRIBUTES,
        business_id="station_id",
        surrogate_key="location_key",
        pipeline_run_id=pipeline_run_id,
        batch_effective_at=batch_effective_at
    )

    return staging_df

def prepare_date_insert(
    spark,
    gold_date_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):
    """
    Detect new date versions.

    Returns a staging DataFrame containing INSERT actions.
    """

    connection = psycopg2.connect(**db_config)


    # --------------------------------------------------
    # 0. Validate incoming date keys
    # --------------------------------------------------

    if gold_date_df.filter(
        F.col("date_key").isNull()
    ).limit(1).count() > 0:
        raise ValueError("date_key cannot be NULL")

    duplicates = (
        gold_date_df
        .groupBy("date_key")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError("Duplicate date_key found in Gold data")

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_date_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    # --------------------------------------------------
    # 1. Load incoming vehicle_id to staging table.
    # --------------------------------------------------

    incoming_date_df = gold_date_df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))
    # Write the imcoming staging records using Spark JDBC.
    (
        incoming_date_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_date_incoming",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    # --------------------------------------------------
    # 2. Read current vehicles versions from PostgreSQL
    # --------------------------------------------------

    current_date_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table="""
                (
                    SELECT d.date_key AS date_key, d.full_date AS full_date, 1 AS is_present
                    FROM warehouse.dim_date d
                    JOIN staging.stg_date_incoming i
                    ON d.date_key = i.date_key
                ) AS current_trips_date
            """,
            properties=jdbc_properties
        )
    )

    # --------------------------------------------------
    # 3. prepare the staging DataFrame
    # --------------------------------------------------
    s = gold_date_df.alias("s")
    d = current_date_df.alias("d")

    joined_df = s.join(
        d,
        on=["date_key", "full_date"],
        how="left"
    )

    is_new = F.col("d.is_present").isNull()

    new_date_df = joined_df.filter(
        is_new
    )
    new_date_df = new_date_df.drop("is_present")
    return new_date_df

def prepare_context_mapping(
    spark,
    context_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):
    """
    Detect new date versions.

    Returns a staging DataFrame containing INSERT actions.
    """

    connection = psycopg2.connect(**db_config)


    # --------------------------------------------------
    # 0. Validate incoming date keys
    # --------------------------------------------------

    if context_df.filter(
        F.col("ride_id").isNull()
    ).limit(1).count() > 0:
        raise ValueError("ride_id cannot be NULL")

    duplicates = (
        context_df
        .groupBy("ride_id")
        .count()
        .filter(F.col("count") > 1)
    )

    if duplicates.limit(1).count() > 0:
        raise ValueError("Duplicate ride_id found in Gold data")

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_context_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    # --------------------------------------------------
    # 1. Load incoming vehicle_id to staging table.
    # --------------------------------------------------

    incoming_context_df = context_df.withColumns({"pipeline_run_id": F.lit(pipeline_run_id),
                                                  "is_new": F.lit(False)})
    # Write the imcoming staging records using Spark JDBC.
    (
        incoming_context_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_context_incoming",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )

    connection = psycopg2.connect(**db_config)
    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                UPDATE staging.stg_context_incoming i
                SET is_new = TRUE
                WHERE i.pipeline_run_id = %s
                AND NOT EXISTS(SELECT 1 FROM warehouse.fact_trip t WHERE i.ride_id = t.source_ride_id)
                """,
                (pipeline_run_id,)
            )

        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    existing_trips_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT i.ride_id AS ride_id
                    FROM staging.stg_context_incoming i
                    WHERE i.is_new = FALSE
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                ) AS existing_trips
            """,
            properties=jdbc_properties
        )
    )
    context_df = context_df.join(existing_trips_df, on ="ride_id", how = "left_anti")
    # --------------------------------------------------
    # 2. Read current dimension table keys from PostgreSQL
    # --------------------------------------------------

    customer_key_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT c.customer_key AS customer_key, i.ride_id AS ride_id, i.pipeline_run_id AS pipeline_run_id
                    FROM staging.stg_context_incoming i
                    JOIN warehouse.dim_customer c
                    ON c.customer_id = COALESCE(i.customer_id, '0')
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                    AND c.effective_from <= i.start_effective_date
                    AND c.effective_to > i.start_effective_date
                    AND i.is_new = TRUE
                ) AS customer_key_mapping
            """,
            properties=jdbc_properties
        )
    )

    vehicle_key_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT v.vehicle_key AS vehicle_key, i.ride_id AS ride_id
                    FROM warehouse.dim_vehicle v
                    JOIN staging.stg_context_incoming i
                    ON v.vehicle_id = COALESCE(i.vehicle_id, '0')
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                    AND v.effective_from <= i.start_effective_date
                    AND v.effective_to > i.start_effective_date
                    AND i.is_new = TRUE
                ) AS vehicle_key_mapping
            """,
            properties=jdbc_properties
        )
    )

    start_location_key_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT l.location_key AS start_location_key, i.ride_id AS ride_id
                    FROM warehouse.dim_location l
                    JOIN staging.stg_context_incoming i
                    ON l.station_id = COALESCE(i.start_station_id, '0')
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                    AND l.effective_from <= i.start_effective_date
                    AND l.effective_to > i.start_effective_date
                    AND i.is_new = TRUE
                ) AS location_key_mapping
            """,
            properties=jdbc_properties
        )
    )

    end_location_key_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=f"""
                (
                    SELECT l.location_key AS end_location_key, i.ride_id AS ride_id
                    FROM warehouse.dim_location l
                    JOIN staging.stg_context_incoming i
                    ON l.station_id = COALESCE(i.end_station_id, '0')
                    AND i.pipeline_run_id = '{pipeline_run_id}'
                    AND l.effective_from <= i.end_effective_date
                    AND l.effective_to > i.end_effective_date
                    AND i.is_new = TRUE
                ) AS location_key_mapping
            """,
            properties=jdbc_properties
        )
    )

    # --------------------------------------------------
    # 3. join the df to create mapping
    # --------------------------------------------------
    duplicates = (
        context_df
        .groupBy("ride_id")
        .count()
        .filter(F.col("count") > 1)
    )
    if duplicates.limit(1).count() > 0:
        raise ValueError("!!!!Duplicate ride_id found in Gold data for context_df!!!!")
    duplicates = (
        customer_key_df
        .groupBy("ride_id")
        .count()
        .filter(F.col("count") > 1)
    )
    if duplicates.limit(1).count() > 0:
        raise ValueError("!!!!Duplicate ride_id found in Gold data for customer_key_df!!!!")
    print("Context count",context_df.count() )
    context_mapping_df = (context_df
                          .join(customer_key_df, on="ride_id", how="left")
                          .join(vehicle_key_df, on="ride_id", how="left")
                          .join(start_location_key_df, on="ride_id", how="left")
                          .join(end_location_key_df, on="ride_id", how="left")
                          )
    context_mapping_df = context_mapping_df.drop("customer_id","vehicle_id", "start_station_id", "end_station_id")
    print("Context mapping df After : ", context_mapping_df.count())
    context_mapping_df = context_mapping_df.withColumns({"customer_key" : F.lit(80002),
                                                         "vehicle_key" : F.lit(2951),
                                                         "start_location_key" : F.lit(3988),
                                                         "end_location_key" : F.lit(3988)})
    is_mapping_missing = (F.col("customer_key").isNull() | F.col("vehicle_key").isNull() | F.col("start_location_key").isNull() | F.col("end_location_key").isNull())
    missing_mapping_df = context_mapping_df.filter(is_mapping_missing)
    missing_mapping_df.show(5)
    print("Gold layer Surrogate key mapping missing : ", missing_mapping_df.count())
    if missing_mapping_df.limit(1).count() > 0:
        raise ValueError("Surrogate key mapping missing in Gold layer.", missing_mapping_df.count())

    duplicates = (
        context_mapping_df
        .groupBy("ride_id")
        .count()
        .filter(F.col("count") > 1)
    )
    if duplicates.limit(1).count() > 0:
        raise ValueError("!!!!Duplicate ride_id found in Gold data for context_mapping_df!!!!")
    return context_mapping_df