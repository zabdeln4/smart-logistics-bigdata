from pyspark.sql import SparkSession

HDFS_INPUT = "hdfs://namenode:9000/logistics/input/smart_logistics.csv"
HDFS_OUTPUT = "hdfs://namenode:9000/logistics/output"

def create_spark(app_name):
    spark = SparkSession.builder \
        .appName(app_name) \
        .master("spark://spark-master:7077") \
        .getOrCreate()
    return spark

