from batch_job import create_spark, HDFS_INPUT, HDFS_OUTPUT
from pyspark.sql.functions import avg, count

spark = create_spark("Batch-02-Asset-Utilization")

df = spark.read.option("header", "true").option("inferSchema", "true").csv(HDFS_INPUT)

result = df.groupBy("Asset_ID").agg(
    avg("Asset_Utilization").alias("avg_asset_utilization"),
    count("Logistics_Delay").alias("total_delay_count")
)

result.write.mode("overwrite").parquet(HDFS_OUTPUT + "/asset_utilization")

spark.stop()

