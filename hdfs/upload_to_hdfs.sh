#!/bin/bash
set -e


echo "Creating HDFS directories..."
docker exec -it namenode mkdir /data
docker cp ../data/smart_logistics.csv namenode:/data/smart_logistics.csv
docker exec -it namenode hdfs dfs -mkdir -p /logistics/input
docker exec -it namenode hdfs dfs -mkdir -p /logistics/output

echo "Uploading CSV to HDFS..."
docker exec -it namenode hdfs dfs -put -f /data/smart_logistics.csv /logistics/input/

echo "Uploading spark files to spark-master directories..."
sudo docker cp spark spark-master:/spark


echo "HDFS upload complete."

