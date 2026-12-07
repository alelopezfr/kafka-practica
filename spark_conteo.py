from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, from_json
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType


def main():
    spark = (
        SparkSession.builder.appName("KafkaSparkConteo")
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

    df_parsed = (
        df_raw.selectExpr("CAST(value AS STRING) AS json_str")
        .select(from_json(col("json_str"), schema).alias("data"))
        .select("data.*")
        .filter(col("device_id").isNotNull())
    )

    df_conteo = (
        df_parsed.groupBy("device_id")
        .agg(count("*").alias("total_eventos"))
        .orderBy("device_id")
    )

    query = (
        df_conteo.writeStream.outputMode("complete")
        .format("console")
        .option("truncate", "false")
        .option("checkpointLocation", "./checkpoints/spark_conteo")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()