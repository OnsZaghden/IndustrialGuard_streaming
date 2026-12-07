from pyspark.sql import SparkSession
from pyspark.sql.types import (
    StructType,
    StructField,
    StringType,
    DoubleType,
    TimestampType
)

# 1. Création de la session Spark
spark = (
    SparkSession.builder
    .appName("IndustrialGuard_Streaming")
    .master("local[*]")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("ERROR")

# 2. Définition du schéma des données
schema = StructType([
    StructField("timestamp", TimestampType(), True),
    StructField("sensor", StringType(), True),
    StructField("value", DoubleType(), True)
])

# 3. Définition de la source Streaming
input_path = "data/stream_input"

stream_df = (
    spark.readStream
    .schema(schema)
    .json(input_path)
)

# 4. Affichage des données dans la console (Sink)
query = (
    stream_df.writeStream
    .format("console")
    .outputMode("append")
    .option("truncate", "false")
    .trigger(processingTime="5 seconds")
    .start()
)

print("INDUSTRIALGUARD - STREAMING DEMARRE")
query.awaitTermination()