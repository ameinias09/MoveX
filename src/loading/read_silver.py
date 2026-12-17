
def read_silver_files(spark, silver_path):
    silver_df = spark.read.parquet(silver_path)

    return silver_df