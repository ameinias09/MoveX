import psycopg2
import pyspark.sql.functions as F


def apply_customer_scd2(
    pipeline_run_id,
    batch_effective_at,
    db_config
):

    connection = psycopg2.connect(**db_config)

    inserted_count = 0
    expired_count = 0

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:

            # ------------------------------------------
            # 1. Serialize SCD2 runs for this dimension
            # ------------------------------------------

            cursor.execute(
                "SELECT pg_advisory_xact_lock(721001)"
            )

            # ------------------------------------------
            # 2. Expire previous versions
            # ------------------------------------------

            cursor.execute(
                """
                UPDATE warehouse.dim_customer AS target
                SET
                    effective_to = stage.effective_from,
                    is_current = FALSE,
                    updated_at = %s
                FROM staging.stg_customer_scd2 AS stage
                WHERE stage.pipeline_run_id = %s
                  AND stage.action_type = 'EXPIRE'
                  AND target.customer_id = stage.customer_id
                  AND target.is_current = TRUE
                """,
                (batch_effective_at, pipeline_run_id)
            )

            expired_count = cursor.rowcount

            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_customer_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'EXPIRE'
                """,
                (pipeline_run_id,)
            )

            expected_expired_count = cursor.fetchone()[0]

            if expired_count != expected_expired_count:
                raise RuntimeError(
                    "Customer expiration mismatch. "
                    f"Expected {expected_expired_count}, "
                    f"expired {expired_count}."
                )

            # ------------------------------------------
            # 3. Insert new customer versions
            # ------------------------------------------

            cursor.execute(
                """
                INSERT INTO warehouse.dim_customer (
                    customer_id,
                    first_name,
                    last_name,
                    email,
                    phone,
                    date_of_birth,
                    membership_type,
                    account_status,
                    home_city,
                    effective_from,
                    effective_to,
                    is_current,
                    created_at,
                    updated_at
                )
                SELECT
                    customer_id,
                    first_name,
                    last_name,
                    email,
                    phone,
                    date_of_birth,
                    membership_type,
                    account_status,
                    home_city,
                    effective_from,
                    TIMESTAMP '9999-12-31 23:59:59',
                    TRUE,
                    %s,
                    %s
                FROM staging.stg_customer_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (
                    batch_effective_at,
                    batch_effective_at,
                    pipeline_run_id
                )
            )

            inserted_count = cursor.rowcount
            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_customer_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (pipeline_run_id,)
            )

            expected_inserted_count = cursor.fetchone()[0]

            if inserted_count != expected_inserted_count:
                raise RuntimeError(
                    "Customer insertion mismatch. "
                    f"Expected {expected_inserted_count}, "
                    f"inserted {inserted_count}."
                )
            # ------------------------------------------
            # 4. Remove staging records for this run
            # ------------------------------------------

            cursor.execute(
                """
                DELETE FROM staging.stg_customer_scd2
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

            cursor.execute(
                """
                DELETE FROM staging.stg_customer_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        # Both expiration and insertion commit together.
        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    return {
        "inserted_count": inserted_count,
        "expired_count": expired_count
    }


def apply_vehicle_scd2(
    pipeline_run_id,
    batch_effective_at,
    db_config
):

    connection = psycopg2.connect(**db_config)

    inserted_count = 0
    expired_count = 0

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:

            # ------------------------------------------
            # 1. Serialize SCD2 runs for this dimension
            # ------------------------------------------

            cursor.execute(
                "SELECT pg_advisory_xact_lock(721001)"
            )

            # ------------------------------------------
            # 2. Expire previous versions
            # ------------------------------------------

            cursor.execute(
                """
                UPDATE warehouse.dim_vehicle AS target
                SET
                    effective_to = stage.effective_from,
                    is_current = FALSE,
                    updated_at = %s
                FROM staging.stg_vehicle_scd2 AS stage
                WHERE stage.pipeline_run_id = %s
                  AND stage.action_type = 'EXPIRE'
                  AND target.vehicle_id = stage.vehicle_id
                  AND target.is_current = TRUE
                """,
                (batch_effective_at, pipeline_run_id)
            )

            expired_count = cursor.rowcount

            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_vehicle_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'EXPIRE'
                """,
                (pipeline_run_id,)
            )

            expected_expired_count = cursor.fetchone()[0]

            if expired_count != expected_expired_count:
                raise RuntimeError(
                    "Vehicle expiration mismatch. "
                    f"Expected {expected_expired_count}, "
                    f"expired {expired_count}."
                )

            # ------------------------------------------
            # 3. Insert new vehicle versions
            # ------------------------------------------

            cursor.execute(
                """
                INSERT INTO warehouse.dim_vehicle (
                    vehicle_id,
                    registration_number,
                    vehicle_type,
                    manufacturer,
                    model,
                    manufacture_year,
                    fuel_type,
                    vehicle_status,
                    deployment_city,
                    commissioned_date,
                    retired_date,
                    effective_from,
                    effective_to,
                    is_current,
                    created_at,
                    updated_at
                )
                SELECT
                    vehicle_id,
                    registration_number,
                    vehicle_type,
                    manufacturer,
                    model,
                    manufacture_year,
                    fuel_type,
                    vehicle_status,
                    deployment_city,
                    commissioned_date,
                    retired_date,
                    effective_from,
                    TIMESTAMP '9999-12-31 23:59:59',
                    TRUE,
                    %s,
                    %s
                FROM staging.stg_vehicle_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (
                    batch_effective_at,
                    batch_effective_at,
                    pipeline_run_id
                )
            )

            inserted_count = cursor.rowcount
            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_vehicle_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (pipeline_run_id,)
            )

            expected_inserted_count = cursor.fetchone()[0]

            if inserted_count != expected_inserted_count:
                raise RuntimeError(
                    "Vehicle insertion mismatch. "
                    f"Expected {expected_inserted_count}, "
                    f"inserted {inserted_count}."
                )
            # ------------------------------------------
            # 4. Remove staging records for this run
            # ------------------------------------------

            cursor.execute(
                """
                DELETE FROM staging.stg_vehicle_scd2
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

            cursor.execute(
                """
                DELETE FROM staging.stg_vehicle_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        # Both expiration and insertion commit together.
        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    return {
        "inserted_count": inserted_count,
        "expired_count": expired_count
    }


def apply_location_scd2(
    pipeline_run_id,
    batch_effective_at,
    db_config
):

    connection = psycopg2.connect(**db_config)

    inserted_count = 0
    expired_count = 0

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:

            # ------------------------------------------
            # 1. Serialize SCD2 runs for this dimension
            # ------------------------------------------

            cursor.execute(
                "SELECT pg_advisory_xact_lock(721001)"
            )

            # ------------------------------------------
            # 2. Expire previous versions
            # ------------------------------------------

            cursor.execute(
                """
                UPDATE warehouse.dim_location AS target
                SET
                    effective_to = stage.effective_from,
                    is_current = FALSE,
                    updated_at = %s
                FROM staging.stg_location_scd2 AS stage
                WHERE stage.pipeline_run_id = %s
                  AND stage.action_type = 'EXPIRE'
                  AND target.station_id = stage.station_id
                  AND target.is_current = TRUE
                """,
                (batch_effective_at, pipeline_run_id)
            )

            expired_count = cursor.rowcount

            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_location_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'EXPIRE'
                """,
                (pipeline_run_id,)
            )

            expected_expired_count = cursor.fetchone()[0]

            if expired_count != expected_expired_count:
                raise RuntimeError(
                    "Location expiration mismatch. "
                    f"Expected {expected_expired_count}, "
                    f"expired {expired_count}."
                )

            # ------------------------------------------
            # 3. Insert new location versions
            # ------------------------------------------

            cursor.execute(
                """
                INSERT INTO warehouse.dim_location (
                    station_id,
                    station_name,
                    latitude,
                    longitude,
                    effective_from,
                    effective_to,
                    is_current,
                    created_at,
                    updated_at
                )
                SELECT
                    station_id,
                    station_name,
                    latitude,
                    longitude,
                    effective_from,
                    TIMESTAMP '9999-12-31 23:59:59',
                    TRUE,
                    %s,
                    %s
                FROM staging.stg_location_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (
                    batch_effective_at,
                    batch_effective_at,
                    pipeline_run_id
                )
            )

            inserted_count = cursor.rowcount
            # Validate: every requested expiration must
            # match exactly one current warehouse record.

            cursor.execute(
                """
                SELECT COUNT(*)
                FROM staging.stg_location_scd2
                WHERE pipeline_run_id = %s
                  AND action_type = 'INSERT'
                """,
                (pipeline_run_id,)
            )

            expected_inserted_count = cursor.fetchone()[0]

            if inserted_count != expected_inserted_count:
                raise RuntimeError(
                    "Location insertion mismatch. "
                    f"Expected {expected_inserted_count}, "
                    f"inserted {inserted_count}."
                )
            # ------------------------------------------
            # 4. Remove staging records for this run
            # ------------------------------------------

            cursor.execute(
                """
                DELETE FROM staging.stg_location_scd2
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

            cursor.execute(
                """
                DELETE FROM staging.stg_location_incoming
                WHERE pipeline_run_id = %s
                """,
                (pipeline_run_id,)
            )

        # Both expiration and insertion commit together.
        connection.commit()

    except Exception:
        connection.rollback()
        raise

    finally:
        connection.close()

    return {
        "inserted_count": inserted_count,
        "expired_count": expired_count
    }


def write_date_dim(
    date_df,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):

    # Write the new date records using Spark JDBC.
    (
        date_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="warehouse.dim_date",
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

def write_trip_fact(
    trip_df,
    spark,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):

    trip_df = trip_df.withColumn("pipeline_run_id", F.lit(pipeline_run_id))

    if trip_df.filter(
        F.col("source_ride_id").isNull()
    ).limit(1).count() > 0:
        raise ValueError("source_ride_id cannot be NULL")

    duplicates = (
        trip_df
        .groupBy("source_ride_id")
        .count()
        .filter(F.col("count") > 1)
    )
    if duplicates.limit(1).count() > 0:
        raise ValueError("Duplicate source_ride_id found in Gold data")

    # Write the new date records using Spark JDBC.
    (
        trip_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="warehouse.fact_trip",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    count_query = f"(SELECT COUNT(*) AS appended_count FROM warehouse.fact_trip WHERE pipeline_run_id = '{pipeline_run_id}') AS tmp"
    appended_count = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=count_query,
            properties=jdbc_properties
        )
    ).first()["appended_count"]
    expected_count = trip_df.count()
    if appended_count != trip_df.count() :
        raise ValueError(
        f"Fact count mismatch. Expected {expected_count}, "
        f"found {appended_count}."
    )
    connection = psycopg2.connect(**db_config)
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