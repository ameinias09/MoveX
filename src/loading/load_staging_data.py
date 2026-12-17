import psycopg2

def write_customer_stage(
    staging_df,
    spark,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):

    # Remove previous staging rows for this run before retrying.
    # A row-count check below detects incomplete JDBC writes.
    connection = psycopg2.connect(**db_config)

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_customer_scd2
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

    # Write the staging records using Spark JDBC.
    (
        staging_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_customer_scd2",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )

    count_query = f"(SELECT COUNT(*) AS appended_count FROM staging.stg_customer_scd2 WHERE pipeline_run_id = '{pipeline_run_id}') AS tmp"
    appended_count = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=count_query,
            properties=jdbc_properties
        )
    ).first()["appended_count"]
    if appended_count != staging_df.count() :
        raise ValueError("Customer staging appended count doesn't match with DataFrame count")

def write_vehicle_stage(
    staging_df,
    spark,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):

    # Remove previous staging rows for this run before retrying.
    # A row-count check below detects incomplete JDBC writes.
    connection = psycopg2.connect(**db_config)

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_vehicle_scd2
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

    # Write the staging records using Spark JDBC.
    (
        staging_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_vehicle_scd2",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    count_query = f"(SELECT COUNT(*) AS appended_count FROM staging.stg_vehicle_scd2 WHERE pipeline_run_id = '{pipeline_run_id}') AS tmp"
    appended_count = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=count_query,
            properties=jdbc_properties
        )
    ).first()["appended_count"]
    if appended_count != staging_df.count() :
        raise ValueError("Vehicle staging appended count doesn't match with DataFrame count")


def write_location_stage(
    staging_df,
    spark,
    db_config,
    jdbc_url,
    jdbc_properties,
    pipeline_run_id
):

    # Remove previous staging rows for this run before retrying.
    # A row-count check below detects incomplete JDBC writes.
    connection = psycopg2.connect(**db_config)

    try:
        connection.autocommit = False

        with connection.cursor() as cursor:
            cursor.execute(
                """
                DELETE FROM staging.stg_location_scd2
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

    # Write the staging records using Spark JDBC.
    (
        staging_df.write
        .format("jdbc")
        .options(
            url=jdbc_url,
            dbtable="staging.stg_location_scd2",
            user=jdbc_properties["user"],
            password=jdbc_properties["password"],
            driver="org.postgresql.Driver"
        )
        .mode("append")
        .save()
    )
    count_query = f"(SELECT COUNT(*) AS appended_count FROM staging.stg_location_scd2 WHERE pipeline_run_id = '{pipeline_run_id}') AS tmp"
    appended_count = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table=count_query,
            properties=jdbc_properties
        )
    ).first()["appended_count"]
    if appended_count != staging_df.count() :
        raise ValueError("Location staging appended count doesn't match with DataFrame count")