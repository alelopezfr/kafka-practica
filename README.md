# Pipeline de Procesamiento de Datos IoT en Tiempo Real con Apache Kafka, MongoDB y PySpark

Este proyecto implementa una arquitectura completa de ingesta, filtrado, persistencia y analítica en tiempo real (streaming) para lecturas provenientes de dispositivos IoT. El sistema conecta productores simulados en Python con Apache Kafka (ejecutado en modo KRaft sin ZooKeeper), almacena registros históricos y alertas críticas en MongoDB y realiza agregaciones continuas mediante PySpark Structured Streaming en entorno Windows.

---

## Arquitectura General del Flujo

[Sensores IoT Simulados]
        |
        v  (JSON via kafka-python)
[Apache Kafka - Topic: iot_lecturas]
        |
        +--> [consumidor_mongodb.py] --> MongoDB (db_iot: histórico de lecturas)
        |
        +--> [filtro_alertas.py]     --> MongoDB (db_iot.alertas_temperatura > 30 °C)
        |
        +--> [PySpark Structured Streaming]
                  +--> spark_conteo.py  (Conteo acumulado por device_id)
                  +--> spark_ventana.py (Ventanas deslizantes de 1 min cada 30 s)

---

## Requisitos del Entorno

Para reproducir la ejecución completa del pipeline en Windows se utilizaron las siguientes herramientas y configuraciones:

- Contenedores (Docker Desktop):
  - Apache Kafka (KRaft): Broker activo en localhost:9092 con el topic iot_lecturas.
  - MongoDB: Instancia local con base de datos db_iot.
- Entorno Python:
  - Python 3.12 aislado dentro de un entorno virtual (.venv).
  - Dependencias principales: kafka-python, pymongo, pyspark==3.5.3.
- Dependencias de Sistema para Spark en Windows:
  - Java JDK 17 (Eclipse Temurin): Requerido por el gateway JVM de PySpark (JAVA_HOME configurado).
  - Binarios nativos de Hadoop 3.3.5: winutils.exe y hadoop.dll ubicados en C:\hadoop\bin (HADOOP_HOME=C:\hadoop) para gestionar permisos y directorios de checkpoints en Windows.
  - Conector Kafka-Spark: org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3 descargado dinámicamente vía Maven/Ivy.

---

## Estructura del Proyecto y Descripción de Scripts

kafka-practica/
├── .venv/                  # Entorno virtual de Python
├── checkpoints/            # Estado y offsets de PySpark Structured Streaming
│   ├── spark_conteo/
│   └── spark_ventana/
├── productor_sensor.py     # Productor base de telemetría IoT
├── productor_iot.py        # Productor continuo de lecturas JSON hacia Kafka
├── consumidor_mongodb.py   # Consumidor de persistencia general en MongoDB
├── filtro_alertas.py       # Consumidor con regla de negocio para alertas térmicas
├── spark_conteo.py         # Agregación en streaming de eventos totales por dispositivo
├── spark_ventana.py        # Analítica por ventanas temporales deslizantes y promedios
└── README.md               # Documentación técnica del proyecto

### 1. Ingesta de Datos (productor_sensor.py y productor_iot.py)
Simulan nodos sensores distribuidos (esp32-rack-01, esp32-rack-02 y esp32-invernadero-01) que generan eventos en formato JSON con estructura homogénea:
- lectura_id: Identificador incremental del mensaje.
- device_id: Identificador del microcontrolador/sensor origen.
- temperatura_c: Temperatura medida en grados Celsius.
- humedad_pct: Porcentaje de humedad relativa.
- timestamp: Marca de tiempo ISO-8601 en UTC (+00:00).

Cada lectura se serializa en UTF-8 y se publica de manera continua en el topic iot_lecturas.

### 2. Persistencia Histórica (consumidor_mongodb.py)
Se suscribe al topic iot_lecturas en Kafka, deserializa cada carga útil JSON y realiza la inserción directa en MongoDB dentro de la base de datos db_iot. Garantiza el respaldo completo de todas las lecturas generadas por los dispositivos sin aplicar filtros restrictivos.

### 3. Detección y Almacenamiento de Alertas (filtro_alertas.py)
Implementa un consumidor especializado que evalúa en tiempo real el campo de temperatura de cada evento recibido desde Kafka:
- Regla de filtrado: Solo procesa lecturas cuya temperatura supere estrictamente el umbral crítico de 30 °C (temperatura > 30).
- Enriquecimiento: Añade metadatos de diagnóstico (alerta: "TEMPERATURA_ALTA", umbral_c: 30) antes de guardar el documento en la colección db_iot.alertas_temperatura.
- Validación: Comprobado mediante mongosh verificando el conteo de alertas almacenadas y confirmando 0 documentos con temperatura igual o inferior a 30 °C.

### 4. Conteo Acumulado en Tiempo Real (spark_conteo.py)
Job de PySpark Structured Streaming que consume iot_lecturas desde localhost:9092:
- Parsea el flujo binario value de Kafka aplicando un StructType explícito.
- Agrupa los registros válidos por device_id.
- Calcula el total acumulado de eventos (total_eventos) en modo de salida complete, actualizando la tabla en consola conforme arriban nuevos micro-lotes (batches) y persistiendo su progreso en ./checkpoints/spark_conteo.

### 5. Analítica por Ventanas Deslizantes (spark_ventana.py)
Job de PySpark Structured Streaming orientado al análisis temporal de series de sensores:
- Convierte el campo timestamp a tipo TimestampType (event_time) y define una marca de agua (watermark) de 2 minutes para tolerar eventos tardíos.
- Agrupa las lecturas en ventanas deslizantes de 1 minute con desplazamiento cada 30 seconds (window(col("event_time"), "1 minute", "30 seconds")) por device_id.
- Calcula simultáneamente la densidad de tráfico (eventos_en_ventana) y la temperatura media (temp_promedio) por dispositivo y ventana, escribiendo los resultados en consola y guardando estado en ./checkpoints/spark_ventana.

---

## Guía Rápida de Ejecución

### Paso 1: Verificar contenedores y activar el entorno virtual
Asegúrate de tener corriendo los contenedores de Kafka y MongoDB en Docker Desktop, abre PowerShell en la carpeta del proyecto y activa .venv:

cd C:\Users\alelo\OneDrive\Escritorio\kafka-practica
.\.venv\Scripts\Activate.ps1

### Paso 2: Iniciar la generación de eventos (Terminal 1)
python productor_iot.py

### Paso 3: Ejecutar consumidores de MongoDB (Terminal 2)
Para registrar alertas de temperatura alta (> 30 °C):
python filtro_alertas.py

Para verificar los registros almacenados en MongoDB mediante mongosh:
docker exec -it mongo-iot mongosh

Dentro de mongosh:
use db_iot
db.alertas_temperatura.countDocuments()
db.alertas_temperatura.countDocuments({ temperatura: { $lte: 30 } })
db.alertas_temperatura.find({}, { _id: 0 }).limit(5).toArray()

### Paso 4: Ejecutar analítica en streaming con PySpark (Terminal 3)
Configura las variables de entorno de Java y Hadoop en la sesión de PowerShell y lanza cada job por separado:

$env:JAVA_HOME = "C:\Program Files\Eclipse Adoptium\jdk-17.0.21.10002-hotspot"
$env:HADOOP_HOME = "C:\hadoop"
$env:Path = "$env:JAVA_HOME\bin;$env:HADOOP_HOME\bin;$env:Path"

# 1. Conteo acumulado por dispositivo (detener con Ctrl + C tras capturar evidencia)
python spark_conteo.py

# 2. Ventanas deslizantes y temperatura promedio
python spark_ventana.py

---

## Solución de Problemas Frecuentes en Windows

- Java not found and JAVA_HOME environment variable is not set: Verifica que JDK 17 esté instalado y exporta $env:JAVA_HOME junto con $env:JAVA_HOME\bin en $env:Path antes de ejecutar los scripts de PySpark.
- HADOOP_HOME and hadoop.home.dir are unset o NativeIO$Windows.access0: Asegúrate de contar tanto con winutils.exe como con hadoop.dll (Hadoop 3.3.5) dentro de C:\hadoop\bin y definir $env:HADOOP_HOME = "C:\hadoop".
- Reinicio limpio de offsets en Spark: Si necesitas recalcular los lotes desde cero, detén el script de Spark y elimina la carpeta ./checkpoints antes de volver a iniciarlo.