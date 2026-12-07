import json
from confluent_kafka import Consumer, KafkaError, KafkaException
from pymongo import MongoClient

CONSUMER_CONF = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "grupo-mongo-alertas-v1",
    "auto.offset.reset": "earliest",
}
TOPIC = "alertas_temperatura"
MONGO_URI = "mongodb://localhost:27017"


def main():
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client["db_iot"]["alertas_temperatura"]

    consumer = Consumer(CONSUMER_CONF)
    consumer.subscribe([TOPIC])

    print(f"Guardando alertas de '{TOPIC}' en db_iot.alertas_temperatura...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._UNKNOWN_TOPIC_OR_PART:
                    continue
                raise KafkaException(msg.error())

            doc = json.loads(msg.value().decode("utf-8"))
            if float(doc.get("temperatura", 0)) > 30.0:
                coleccion.insert_one(doc)
                print(f"[MONGO ALERTA] {doc}")
    except KeyboardInterrupt:
        print("\nDeteniendo consumidor_mongodb...")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()