import json
from confluent_kafka import Consumer, KafkaError, KafkaException, Producer

CONSUMER_CONF = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "grupo-filtro-alertas-v1",
    "auto.offset.reset": "earliest",
}
PRODUCER_CONF = {"bootstrap.servers": "localhost:9092"}

TOPIC_IN = "sensores_raw"
TOPIC_OUT = "alertas_temperatura"
UMBRAL_TEMP = 30.0


def main():
    consumer = Consumer(CONSUMER_CONF)
    producer = Producer(PRODUCER_CONF)
    consumer.subscribe([TOPIC_IN])

    print(f"Filtrando '{TOPIC_IN}' con temperatura > {UMBRAL_TEMP}°C hacia '{TOPIC_OUT}'...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._UNKNOWN_TOPIC_OR_PART:
                    continue
                raise KafkaException(msg.error())

            data = json.loads(msg.value().decode("utf-8"))
            temp = float(data.get("temperatura", 0))

            if temp > UMBRAL_TEMP:
                data["alerta"] = "TEMPERATURA_ALTA"
                data["umbral_c"] = UMBRAL_TEMP
                producer.produce(
                    TOPIC_OUT,
                    key=str(data.get("sensor_id", "")),
                    value=json.dumps(data).encode("utf-8"),
                )
                producer.poll(0)
                print(f"[ALERTA ENVIADA] sensor={data['sensor_id']} | temp={temp}°C")
            else:
                print(f"[DESCARTADO] sensor={data['sensor_id']} | temp={temp}°C")
    except KeyboardInterrupt:
        print("\nDeteniendo filtro_alertas...")
    finally:
        producer.flush()
        consumer.close()


if __name__ == "__main__":
    main()