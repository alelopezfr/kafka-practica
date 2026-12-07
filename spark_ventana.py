from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, count, from_json, to_timestamp, window
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder.appName("KafkaSparkVentana")
        .config("spark.jars.packages", "org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.3")
        .config("spark.sql.shuffle.partitions", "2")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    schema = StructType(
        [
            StructField("lectura_id", IntegerType(), True),
            StructField("device_id", StringType(), True),
            StructField("temperatura_c", DoubleType(), True),
            StructField("humedad_pct", DoubleType(), True),
            StructField("timestamp", StringType(), True),
        ]
    )

    df_raw = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", "localhost:9092")
        .option("subscribe", "iot_lecturas")
        .option("startingOffsets", "earliest")
        .load()
    )

    df_events = (
        df_raw.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("timestamp")))
        .filter(col("device_id").isNotNull() & col("event_time").isNotNull())
    )

    df_ventana = (
        df_events.withWatermark("event_time", "2 minutes")
        .groupBy(
            window(col("event_time"), "1 minute", "30 seconds"),
            col("device_id"),
        )
        .agg(
            count("*").alias("eventos_en_ventana"),
            avg("temperatura_c").alias("temp_promedio"),
        )
        .select(
            col("window.start").alias("inicio_ventana"),
            col("window.end").alias("fin_ventana"),
            col("device_id"),
            col("eventos_en_ventana"),
            col("temp_promedio"),
        )
        .orderBy("inicio_ventana", "device_id")
    )

    query = (
        df_ventana.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "./checkpoints/spark_ventana")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()