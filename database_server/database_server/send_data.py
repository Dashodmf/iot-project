import os
import time
import json
import paho.mqtt.client as mqtt
from influxdb_client import InfluxDBClient, Point, WritePrecision
from influxdb_client.client.write_api import SYNCHRONOUS

# InfluxDB Configuration
url = os.getenv("INFLUXDB_URL", "http://influxdb:8086")
token = os.getenv("INFLUXDB_TOKEN", "my-super-secret-auth-token")
org = os.getenv("INFLUXDB_ORG", "my-org")
bucket = os.getenv("INFLUXDB_BUCKET", "sensor_data")

# MQTT Configuration
MQTT_BROKER = os.getenv("MQTT_BROKER", "host.docker.internal")
MQTT_PORT = int(os.getenv("MQTT_PORT", 1883))

# Store latest sensor values
sensor_data = {
    "air_temp": None,
    "humidity": None,
    "light": None
}

def on_connect(client, userdata, flags, rc, properties=None):
    print(f"Connected to MQTT Broker: {MQTT_BROKER}", flush=True)
    client.subscribe("iot/sensors/#")
    print("Subscribed to iot/sensors/#", flush=True)

def on_message(client, userdata, msg):
    try:
        payload = msg.payload.decode()
        sensor_name = msg.topic.split("/")[-1]

        if sensor_name == "air_temp":
            sensor_data["air_temp"] = float(payload)
            print(f"Received air_temp: {payload}", flush=True)

        elif sensor_name == "humidity":
            sensor_data["humidity"] = float(payload)
            print(f"Received humidity: {payload}", flush=True)

        elif sensor_name == "light":
            sensor_data["light"] = 1 if payload == "on" else 0
            print(f"Received light: {payload}", flush=True)

    except Exception as e:
        print(f"Error processing message: {e}", flush=True)

def main():
    # Connect MQTT
    mqtt_client = mqtt.Client(mqtt.CallbackAPIVersion.VERSION2)
    mqtt_client.on_connect = on_connect
    mqtt_client.on_message = on_message

    print(f"Connecting to MQTT broker at {MQTT_BROKER}:{MQTT_PORT}...", flush=True)
    connected = False
    while not connected:
        try:
            mqtt_client.connect(MQTT_BROKER, MQTT_PORT, 60)
            connected = True
        except Exception as e:
            print(f"Waiting for broker... ({e})", flush=True)
            time.sleep(1)

    mqtt_client.loop_start()

    # Connect InfluxDB
    print(f"Connecting to InfluxDB at {url}...", flush=True)
    with InfluxDBClient(url=url, token=token, org=org) as influx_client:
        write_api = influx_client.write_api(write_options=SYNCHRONOUS)
        print("Starting data transmission loop...", flush=True)

        while True:
            try:
                # Only write if we have real data
                if sensor_data["air_temp"] is not None:
                    point = Point("environment") \
                        .tag("location", "office") \
                        .field("temperature", sensor_data["air_temp"])

                    if sensor_data["humidity"] is not None:
                        point = point.field("humidity", sensor_data["humidity"])

                    if sensor_data["light"] is not None:
                        point = point.field("light", sensor_data["light"])

                    point = point.time(time.time_ns(), WritePrecision.NS)
                    write_api.write(bucket=bucket, org=org, record=point)
                    print(f"Saved to InfluxDB → Temp={sensor_data['air_temp']}, Humidity={sensor_data['humidity']}, Light={sensor_data['light']}", flush=True)
                else:
                    print("Waiting for ESP32 data...", flush=True)

                time.sleep(2)

            except Exception as e:
                print(f"Error writing to InfluxDB: {e}", flush=True)
                time.sleep(10)

if __name__ == "__main__":
    main()