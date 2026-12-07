import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

CONF = {"bootstrap.servers": "localhost:9092"}
TOPIC = "sensores_raw"


def on_delivery(err, msg):
    if err:
        print(f"[ERROR] {err}")
    else:
        print(f"[RAW -> {msg.topic()}] {msg.value().decode('utf-8')}")


def main():
    producer = Producer(CONF)
    sensores = ["sensor-a1", "sensor-b2", "sensor-c3"]

    print(f"Enviando lecturas de sensores a '{TOPIC}'... (Ctrl+C para detener)")
    try:
        idx = 1
        while True:
            evento = {
                "evento_id": idx,
                "sensor_id": random.choice(sensores),
                "temperatura": round(random.uniform(22.0, 38.0), 2),
                "unidad": "C",
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            producer.produce(
                TOPIC,
                key=evento["sensor_id"],
                value=json.dumps(evento).encode("utf-8"),
                callback=on_delivery,
            )
            producer.poll(0)
            idx += 1
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nDeteniendo productor_sensor...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()