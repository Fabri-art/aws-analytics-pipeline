"""AWS Glue Spark job: CSV crudo a Parquet Snappy."""

import re
import sys

from awsglue.utils import getResolvedOptions
from pyspark.sql import SparkSession
from pyspark.sql.functions import abs as spark_abs
from pyspark.sql.functions import col, count, isnan, lit, to_date, trim, when
from pyspark.sql.functions import sum as spark_sum

BUCKET_PATTERN = re.compile(r"^[a-z0-9][a-z0-9.-]{1,61}[a-z0-9]$")

args = getResolvedOptions(sys.argv, ["JOB_NAME", "BUCKET"])
bucket = args["BUCKET"].strip()
if not BUCKET_PATTERN.match(bucket):
    raise ValueError(f"Nombre de bucket S3 inválido: {bucket!r}")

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
).cache()

invalid_condition = (
    col("id_venta").isNull()
    | (col("id_venta") <= 0)
    | col("fecha").isNull()
    | col("producto").isNull()
    | (trim(col("producto")) == "")
    | col("categoria").isNull()
    | (trim(col("categoria")) == "")
    | col("cantidad").isNull()
    | (col("cantidad") <= 0)
    | col("precio_unitario").isNull()
    | isnan(col("precio_unitario"))
    | (col("precio_unitario") <= 0)
    | col("total_venta").isNull()
    | isnan(col("total_venta"))
    | (col("total_venta") <= 0)
    | (spark_abs(col("total_venta") - (col("cantidad") * col("precio_unitario"))) > 0.01)
)

try:
    metrics = limpio.agg(
        count(lit(1)).alias("conteo"),
        spark_sum(when(invalid_condition, 1).otherwise(0)).alias("invalidos"),
    ).collect()[0]
    conteo = int(metrics["conteo"])
    invalidos = int(metrics["invalidos"] or 0)

    print(f"REGISTROS_LEIDOS={conteo}; REGISTROS_INVALIDOS={invalidos}")
    if conteo != 55000 or invalidos:
        raise ValueError(f"Datos inesperados: {conteo} filas, {invalidos} inválidas")

    limpio.write.mode("overwrite").option("compression", "snappy").parquet(destino)
    print(f"REGISTROS_ESCRITOS={conteo}; DESTINO={destino}")
finally:
    limpio.unpersist()
