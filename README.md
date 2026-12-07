# Pipeline IoT con Kafka, MongoDB y PySpark

Proyecto de procesamiento de datos de sensores IoT en tiempo real utilizando Apache Kafka (modo KRaft), MongoDB en Docker y PySpark Structured Streaming en Windows.

## Scripts del proyecto

* **`productor_sensor.py` / `productor_iot.py`**: Genera y publica lecturas simuladas de dispositivos IoT (como `device_id`, `temperatura_c`, `humedad_pct` y `timestamp`) hacia el *topic* `iot_lecturas` de Kafka.
* **`consumidor_mongodb.py`**: Consume los eventos de Kafka y los persiste en MongoDB para su almacenamiento histórico.
* **`filtro_alertas.py`**: Filtra lecturas críticas de temperatura (superiores al umbral de 30 °C) y guarda las alertas generadas en la colección correspondiente de MongoDB.
* **`spark_conteo.py`**: Lee el flujo continuo del *topic* `iot_lecturas` con PySpark Structured Streaming y calcula el acumulado de eventos (`total_eventos`) por `device_id`.
* **`spark_ventana.py`**: Procesa el *stream* de lecturas de Kafka mediante ventanas de tiempo deslizantes (`1 minute` cada `30 seconds`) por `device_id`, calculando `eventos_en_ventana` y `temp_promedio`.

## Requisitos principales

* Python (entorno virtual `.venv`) con `pyspark` y conector de Kafka (`spark-sql-kafka-0-10_2.12:3.5.3`).
* Java 17 (`JAVA_HOME` configurado) y Hadoop binaries en Windows (`HADOOP_HOME` con `winutils.exe` y `hadoop.dll`).
* Contenedores activos de Kafka y MongoDB.