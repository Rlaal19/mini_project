import paho.mqtt.client as mqtt
import json
import time

# Define Variables
MQTT_HOST = "172.16.2.117"
MQTT_PORT = 1883
MQTT_KEEPALIVE_INTERVAL = 45
MQTT_TOPIC = "test_battery"

# Define on_publish event function
def on_publish(client, userdata, mid):
    print("Message Published...")

def __main__():
    with open('/Users/parichaya23icloud.com/Desktop/IoT_miniproject/output_cleandata.json', 'r') as file:
        data = json.load(file)

    mqttc = mqtt.Client(protocol=mqtt.MQTTv5)
    mqttc.on_publish = on_publish
    mqttc.connect(MQTT_HOST, MQTT_PORT, MQTT_KEEPALIVE_INTERVAL)
    mqttc.loop_start()

    one_year_ms = 365 * 24 * 60 * 60 * 1000
    time_stamp_past = int(time.time() * 1000) - one_year_ms

    n = 0
    for i in data:
        n+= 1
        time_stamp = time_stamp_past + (n * 30 * 60 * 1000)

        data1 = {
            "name": "6510301011",
            "payload": i,
            "__Timestamp__": time_stamp
        }

        print("Publishing:", json.dumps(data1))  # debug
        mqttc.publish(MQTT_TOPIC, json.dumps(data1), qos=0)
        time.sleep(3)

    mqttc.loop_stop()
    mqttc.disconnect()

if __name__ == "__main__":
    __main__()
