import json
from confluent_kafka import Consumer, KafkaError, KafkaException
from pymongo import MongoClient

KAFKA_CONF = {
    "bootstrap.servers": "localhost:9092",
    "group.id": "grupo-consumidor-iot-v1",
    "auto.offset.reset": "earliest",
}
TOPIC = "iot_lecturas"
MONGO_URI = "mongodb://localhost:27017"


def main():
    mongo_client = MongoClient(MONGO_URI)
    coleccion = mongo_client["db_iot"]["lecturas_iot"]

    consumer = Consumer(KAFKA_CONF)
    consumer.subscribe([TOPIC])

    print(f"Escuchando '{TOPIC}' y guardando en MongoDB (db_iot.lecturas_iot)...")
    try:
        while True:
            msg = consumer.poll(1.0)
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._UNKNOWN_TOPIC_OR_PART:
                    continue
                raise KafkaException(msg.error())

            documento = json.loads(msg.value().decode("utf-8"))
            documento["kafka_partition"] = msg.partition()
            documento["kafka_offset"] = msg.offset()

            resultado = coleccion.insert_one(documento)
            total_docs = coleccion.count_documents({})
            print(
                f"[GUARDADO] _id={resultado.inserted_id} | "
                f"dev={documento['device_id']} | temp={documento['temperatura_c']}°C | "
                f"Total docs: {total_docs}"
            )
    except KeyboardInterrupt:
        print("\nDeteniendo consumidor...")
    finally:
        consumer.close()
        mongo_client.close()


if __name__ == "__main__":
    main()