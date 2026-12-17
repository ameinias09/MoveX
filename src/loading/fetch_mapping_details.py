def read_customer_mapping(
    spark,
    jdbc_url,
    jdbc_properties
):

    customer_mapping_df = (
        spark.read
        .jdbc(
            url=jdbc_url,
            table="""
                (
                    SELECT
                        c.customer_id AS customer_id,
                        customer_key,
                        effective_from,
                        effective_to,
                        is_current
                    FROM warehouse.dim_customer c
                    JOIN staging.stg_customer_incoming i
                    ON c.customer_id = i.customer_id
                    WHERE c.is_current = TRUE
                ) AS customer_mapping
            """,
            properties=jdbc_properties
        )
    )

    return customer_mapping_df