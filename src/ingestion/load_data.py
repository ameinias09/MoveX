from pyspark.sql.functions import current_timestamp, lit

def load_parquet(spark, file_path, output_path, schema, pipeline_run_id):

    data_df = spark.read.csv(path = file_path, header=True, schema=schema, enforceSchema=False)

    data_df = data_df.withColumns({"pipeline_run_id": lit(pipeline_run_id),
                                   "ingested_at": current_timestamp(),
                                   "ingestion_file_path": lit(file_path)})

    data_df.write.mode("overwrite").option("compression", "snappy").parquet(output_path)
    print("Bronze schema data loaded to ", output_path)