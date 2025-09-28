import paho.mqtt.client as mqtt
import json
# Define Variables
MQTT_HOST = "172.16.2.117"
MQTT_PORT = 1883
MQTT_KEEPALIVE_INTERVAL = 45
MQTT_TOPIC = "Battery"

MQTT_MSG=json.dumps({
        "Cycle_Index": "1.0",
        "Discharge Time (s)": "2595.3",
        "Decrement 3.6-3.4V (s)": "1151.4885",
        "Max. Voltage Dischar. (V)": "3.67",
        "Min. Voltage Charg. (V)": "3.211",
        "Time at 4.15V (s)": "5460.001",
        "Time constant current (s)": "6755.01",
        "Charging time (s)": "10777.82",
        "RUL": "1112"
    })
# Define on_publish event function
def on_publish(client, userdata, mid):
    print("Message Published...")
# Initiate MQTT Client
mqttc = mqtt.Client()

# Register publish callback function
mqttc.on_publish = on_publish

# Connect with MQTT Broker
mqttc.connect(MQTT_HOST, MQTT_PORT, MQTT_KEEPALIVE_INTERVAL)        

# Publish message to MQTT Broker    
mqttc.publish(MQTT_TOPIC,MQTT_MSG)

# Disconnect from MQTT_Broker
mqttc.disconnect()