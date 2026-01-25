from batch_job import create_spark, HDFS_INPUT, HDFS_OUTPUT
from pyspark.sql.functions import count

spark = create_spark("Batch-03-Top-Delay-Reasons")

df = spark.read.option("header", "true").option("inferSchema", "true").csv(HDFS_INPUT)

result = df.groupBy("Logistics_Delay_Reason") \
           .agg(count("*").alias("count")) \
           .orderBy("count", ascending=False) \
           .limit(5)

result.write.mode("overwrite").parquet(HDFS_OUTPUT + "/top_delay_reasons")

spark.stop()

