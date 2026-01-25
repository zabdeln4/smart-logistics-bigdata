from batch_job import create_spark, HDFS_INPUT, HDFS_OUTPUT
from pyspark.sql.functions import avg
from pyspark.sql.window import Window
from pyspark.sql.functions import row_number

spark = create_spark("Batch-04-Route-Ranking")

df = spark.read.option("header", "true").option("inferSchema", "true").csv(HDFS_INPUT)

grouped = df.groupBy("Latitude", "Longitude") \
            .agg(avg("Waiting_Time").alias("avg_waiting_time"))

window = Window.orderBy(grouped["avg_waiting_time"].desc())

ranked = grouped.withColumn("rank", row_number().over(window)) \
                .filter("rank <= 10")

ranked.write.mode("overwrite").parquet(HDFS_OUTPUT + "/route_ranking")

spark.stop()

