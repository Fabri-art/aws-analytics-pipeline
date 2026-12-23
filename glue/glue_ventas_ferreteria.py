"""AWS Glue Spark job: CSV crudo a Parquet Snappy."""

import sys
from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import col, to_date

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
bucket = args["BUCKET"]
spark = SparkSession.builder.getOrCreate()

origen = f"s3://{bucket}/raw/ventas_ferreteria.csv"
destino = f"s3://{bucket}/processed/ventas_procesadas/"

df = spark.read.option("header", "true").option("encoding", "UTF-8").csv(origen)
limpio = df.select(
    col("id_venta").cast("bigint").alias("id_venta"),
    to_date(col("fecha"), "yyyy-MM-dd").alias("fecha"),
    col("producto"),
    col("categoria"),
    col("cantidad").cast("int").alias("cantidad"),
    col("precio_unitario").cast("double").alias("precio_unitario"),
    col("total_venta").cast("double").alias("total_venta"),
)

conteo = limpio.count()
invalidos = limpio.filter(
    col("id_venta").isNull()
    | col("fecha").isNull()
    | col("producto").isNull()
    | col("categoria").isNull()
    | col("cantidad").isNull()
    | col("precio_unitario").isNull()
    | col("total_venta").isNull()
    | (col("cantidad") <= 0)
    | (col("precio_unitario") <= 0)
).count()
print(f"REGISTROS_LEIDOS={conteo}; REGISTROS_INVALIDOS={invalidos}")
if conteo != 55000 or invalidos:
    raise ValueError(f"Datos inesperados: {conteo} filas, {invalidos} inválidas")

limpio.write.mode("overwrite").option("compression", "snappy").parquet(destino)
print(f"REGISTROS_ESCRITOS={conteo}; DESTINO={destino}")
