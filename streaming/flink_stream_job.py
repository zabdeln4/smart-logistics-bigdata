import json
import os
from pyflink.common import WatermarkStrategy, Time
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream import StreamExecutionEnvironment, ProcessFunction, WindowFunction
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.datastream.window import TumblingProcessingTimeWindows

# --- Window Function Class ---
class AverageWaitingWindow(WindowFunction):
    def apply(self, key, window, inputs):
        asset_id = key
        total_wait = sum(record['Waiting_Time'] for record in inputs)
        avg_wait = total_wait / len(inputs)
        return [f"WINDOW REPORT: Asset {asset_id} | 5-Min Avg Wait: {avg_wait:.2f} mins"]

# --- Process Function with File Logging ---
class TrafficAlertProcessor(ProcessFunction):
    def __init__(self, log_file):
        self.log_file = log_file

    def process_element(self, value, ctx):
        if value['Traffic_Status'] == 'Heavy' and value['Shipment_Status'] == 'In Transit':
            alert_msg = f"ALERT: Asset {value['Asset_ID']} delayed in HEAVY traffic!"
            
            # 1. Log to the file (Append mode)
            with open(self.log_file, "a") as f:
                f.write(f"{alert_msg}\n")
            
            # 2. Return for printing to console
            return [alert_msg]
        return []

def run_logistics_pipeline():
    env = StreamExecutionEnvironment.get_execution_environment()
    
    # Path Setup
    BASE_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    JAR_PATH = f"file://{os.path.join(BASE_DIR, 'JAR-Files', 'flink-sql-connector-kafka-4.0.0-2.0.jar')}"
    LOG_PATH = os.path.join(BASE_DIR, 'streaming', 'traffic_alerts.log')
    
    env.add_jars(JAR_PATH)

    # Kafka Source
    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers("localhost:9092") \
        .set_topics("logistics_stream") \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .set_starting_offsets(KafkaOffsetsInitializer.latest()) \
        .build()

    ds = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "Kafka Source") \
            .map(lambda x: json.loads(x))

    # We pass the log path to our processor
    ds.process(TrafficAlertProcessor(LOG_PATH)).print()

    # --- TASK 2: 5-Minute Tumbling Window ---
    ds.key_by(lambda x: x['Asset_ID']) \
      .window(TumblingProcessingTimeWindows.of(Time.minutes(5))) \
      .apply(AverageWaitingWindow()) \
      .print()

    print(f"Pipeline Started. Alerts will be logged to: {LOG_PATH}")
    env.execute("Logistics Real-Time Analysis")

if __name__ == "__main__":
    run_logistics_pipeline()