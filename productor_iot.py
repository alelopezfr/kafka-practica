import json
import random
import time
from datetime import datetime, timezone
from confluent_kafka import Producer

CONF = {"bootstrap.servers": "localhost:9092"}
TOPIC = "iot_lecturas"


def delivery_callback(err, msg):
    if err is not None:
        print(f"[ERROR] No se entregó el mensaje: {err}")
    else:
        print(
            f"[ENVIADO] Topic: {msg.topic()} | Partition: {msg.partition()} | "
            f"Offset: {msg.offset()} | Value: {msg.value().decode('utf-8')}"
        )


def main():
    producer = Producer(CONF)
    dispositivos = ["esp32-rack-01", "esp32-rack-02", "esp32-invernadero-01"]

    print(f"Publicando eventos en '{TOPIC}'... (Ctrl+C para detener)")
    try:
        contador = 1
        while True:
            payload = {
                "lectura_id": contador,
                "device_id": random.choice(dispositivos),
                "temperatura_c": round(random.uniform(20.0, 36.0), 2),
                "humedad_pct": round(random.uniform(35.0, 80.0), 2),
                "timestamp": datetime.now(timezone.utc).isoformat(),
            }
            producer.produce(
                TOPIC,
                key=payload["device_id"],
                value=json.dumps(payload).encode("utf-8"),
                callback=delivery_callback,
            )
            producer.poll(0)
            contador += 1
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nDeteniendo productor...")
    finally:
        producer.flush()


if __name__ == "__main__":
    main()