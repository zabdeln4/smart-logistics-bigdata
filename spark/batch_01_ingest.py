from batch_job import create_spark, HDFS_INPUT

spark = create_spark("Batch-01-Ingest")

df = spark.read \
    .option("header", "true") \
    .option("inferSchema", "true") \
    .csv(HDFS_INPUT)

df.printSchema()
df.show(5)

spark.stop()

