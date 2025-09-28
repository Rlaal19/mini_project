from quixstreams import Application
from influxdb_client import InfluxDBClient, Point, WriteOptions
from datetime import datetime, timezone
import os
import json
from datetime import datetime
import logging

# Load environment variables (useful when working locally)
from dotenv import load_dotenv
# load_dotenv(os.path.dirname(os.path.abspath(__file__))+"/.env")
load_dotenv(".env")

# Logggin env
log_level_str = os.getenv("LOG_LEVEL", "INFO").upper()
log_level = getattr(logging, log_level_str, logging.INFO)

logging.basicConfig(
    level=log_level,
    format='[%(asctime)s] [%(levelname)s] %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)

# Config
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "172.16.2.117:9092")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "event-battery")

# --- InfluxDB Setup ---
INFLUX_URL = os.getenv("INFLUX_URL", "http://172.16.2.117:8085")
INFLUX_TOKEN = os.getenv("INFLUX_TOKEN", "eUq5Fj9zSW4lvJtuxymghnC_jJzS8EbNdFkNs_ZCYqsQx3yiHYIR2TxbM5SfpbqKRaxTZIHsJEZ8OMtKpoLv3A==")
INFLUX_ORG = os.getenv("INFLUX_ORG", "org-6510301011")
INFLUX_BUCKET = os.getenv("INFLUX_BUCKET", "bucket-6510301011")

influx_client = InfluxDBClient(url=INFLUX_URL, token=INFLUX_TOKEN, org=INFLUX_ORG)
influx_write = influx_client.write_api(write_options=WriteOptions(batch_size=1, flush_interval=1))

# --- Quix Setup ---
# Config
KAFKA_BROKER = os.getenv("KAFKA_BROKER", "172.16.2.117:9092")
KAFKA_INPUT_TOPIC = os.getenv("KAFKA_INPUT_TOPIC", "event-battery")

app = Application(broker_address=KAFKA_BROKER,
                loglevel="INFO",
                auto_offset_reset="earliest",
                state_dir=os.path.dirname(os.path.abspath(__file__))+"/state/",
                consumer_group="model-influxdbV13"
      )
input_topic = app.topic(KAFKA_INPUT_TOPIC, value_deserializer="json")


def process_event(data):
    # try:
        payload = data.get("payload", {})
        timestamp_ms = data.get("__Timestamp__")
        timestamp = datetime.fromtimestamp(timestamp_ms / 1000.0, tz=timezone.utc) 

        # logging.info(f"[📥] Got message: {data} {timestamp}")


        point = (
            Point(KAFKA_INPUT_TOPIC)
            .tag("name", data.get("name", "unknow"))
            .field("Cycle_Index", float(payload.get("Cycle_Index", 0)))
            .field("Discharge_Time", float(payload.get("Discharge_Time", 0)))
            .field("Decrement_3point6-3point4V", float(payload.get("Decrement", 0)))
            .field("Max_Voltage_Discharg", float(payload.get("Max_Voltage_Discharg", 0)))
            .field("Min_Voltage_Charg", float(payload.get("Min_Voltage_Charg", 0)))
            .field("Time_at_4point15V", float(payload.get("Time", 0)))
            .field("Time_constant_current", float(payload.get("Time_constant_current", 0)))
            .field("Charging_time", float(payload.get("Charging_time", 0)))
            .field("RUL", float(payload.get("RUL", 0)))
            .time(timestamp)
        )

        influx_write.write(bucket=INFLUX_BUCKET, org=INFLUX_ORG, record=point)
        logging.info(f"[✓] Wrote to InfluxDB: {point.to_line_protocol()}")

    # except Exception as e:
    #     logging.error(f"❌ Error processing message: {e}")


# Stream
sdf = app.dataframe(input_topic)
sdf = sdf.apply(process_event)

logging.info(f"Connecting to ...{KAFKA_BROKER}")
logging.info(f"🚀 Listening to Kafka topic: {KAFKA_INPUT_TOPIC}")
app.run()