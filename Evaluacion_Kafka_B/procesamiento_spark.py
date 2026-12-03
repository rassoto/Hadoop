# -*- coding: utf-8 -*-
from __future__ import print_function

import argparse
import json
import os
import sys
import tempfile


TOPICO = "bicing_abastecimiento_rassoto"
DIRECTORIO = "/tmp/evaluacion_kafka_b_rassoto"

SQL_INDICADORES = """
WITH ordenadas AS (
  SELECT num_bikes_available,
         ROW_NUMBER() OVER (
           PARTITION BY station_id
           ORDER BY last_reported DESC, particion DESC, offset_kafka DESC
         ) AS fila
  FROM observaciones
), conteos AS (
  SELECT COUNT(*) AS total_estaciones,
         COUNT(CASE WHEN num_bikes_available = 0 THEN 1 END) AS estaciones_sin_bicicletas,
         COUNT(CASE WHEN num_bikes_available > 0 THEN 1 END) AS estaciones_con_bicicletas
  FROM ordenadas
  WHERE fila = 1
)
SELECT total_estaciones, estaciones_sin_bicicletas, estaciones_con_bicicletas,
       CASE WHEN total_estaciones > 0
            THEN 100.0 * CAST(estaciones_sin_bicicletas AS DOUBLE) / total_estaciones
       END AS porcentaje_estaciones_sin_bicicletas
FROM conteos
"""


def esquema_estacion():
    from pyspark.sql.types import LongType, StringType, StructField, StructType

    return StructType([
        StructField("station_id", StringType()),
        StructField("num_bikes_available", LongType()),
        StructField("num_docks_available", LongType()),
        StructField("last_reported", LongType()),
    ])


def validar(registros):
    from pyspark.sql.functions import col, length, trim

    return registros.filter(
        (length(trim(col("station_id"))) > 0)
        & (col("num_bikes_available") >= 0)
        & (col("last_reported") >= 0)
        & (col("num_docks_available").isNull() | (col("num_docks_available") >= 0))
    )


def capturar(spark, directorio, una_vez):
    from pyspark.sql.functions import col, from_json

    broker = os.getenv("KAFKA_BOOTSTRAP_SPARK", "kafka:9092")
    kafka = (spark.readStream.format("kafka")
             .option("kafka.bootstrap.servers", broker)
             .option("subscribe", TOPICO)
             .option("startingOffsets", "earliest").load())
    registros = kafka.select(
        from_json(col("value").cast("string"), esquema_estacion()).alias("estacion"),
        col("partition").alias("particion"),
        col("offset").alias("offset_kafka"),
    ).select("estacion.*", "particion", "offset_kafka")

    destino = "file://" + os.path.join(directorio, "observaciones")
    checkpoint = "file://" + os.path.join(directorio, "checkpoint")
    escritor = (validar(registros).writeStream.format("json").outputMode("append")
                .option("path", destino).option("checkpointLocation", checkpoint))
    if una_vez:
        escritor = escritor.trigger(once=True)
    else:
        escritor = escritor.trigger(processingTime="5 seconds")

    consulta = escritor.start()
    print("Structured Streaming | tópico={} | checkpoint={}".format(TOPICO, checkpoint))
    sys.stdout.flush()
    ultimo_lote = -1
    try:
        while True:
            terminada = consulta.awaitTermination(1)
            avance = consulta.lastProgress or {}
            if avance.get("numInputRows", 0) and avance["batchId"] > ultimo_lote:
                ultimo_lote = avance["batchId"]
                print("Streaming | lote={} | mensajes={} | fin UTC={} | offsets={}".format(
                    ultimo_lote, avance["numInputRows"], avance["timestamp"],
                    avance["sources"][0]["endOffset"],
                ))
                sys.stdout.flush()
            if terminada:
                break
    except KeyboardInterrupt:
        print("Captura detenida por el usuario")
    finally:
        if consulta.isActive:
            consulta.stop()


def calcular(spark, directorio):
    from pyspark.sql.functions import current_timestamp, date_format
    from pyspark.sql.types import IntegerType, LongType, StructField

    origen = os.path.join(directorio, "observaciones")
    if not os.path.isdir(origen):
        raise SystemExit("Ejecuta primero el modo streaming para guardar observaciones")

    esquema = esquema_estacion().add(StructField("particion", IntegerType())).add(
        StructField("offset_kafka", LongType())
    )
    registros = spark.read.schema(esquema).json("file://" + origen)
    validar(registros).createOrReplaceTempView("observaciones")
    indicadores = spark.sql(SQL_INDICADORES).withColumn(
        "fecha_calculo", date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")
    ).select(
        "fecha_calculo", "total_estaciones", "estaciones_sin_bicicletas",
        "estaciones_con_bicicletas", "porcentaje_estaciones_sin_bicicletas",
    )

    # La serialización en Spark preserva el porcentaje nulo de un corte vacío.
    contenido = indicadores.rdd.map(lambda fila: json.dumps(fila.asDict(), allow_nan=False)).first()
    destino = os.path.join(directorio, "indicadores.json")
    fd, temporal = tempfile.mkstemp(prefix="indicadores-", suffix=".tmp", dir=directorio)
    try:
        with os.fdopen(fd, "wb") as archivo:
            archivo.write((contenido + "\n").encode("utf-8"))
        os.chmod(temporal, 0o644)
        os.rename(temporal, destino)
    finally:
        if os.path.exists(temporal):
            os.unlink(temporal)

    print("=== Cálculo batch de Spark | Indicadores Forma B ===")
    print(json.dumps(json.loads(contenido), indent=2, sort_keys=True))
    print("JSON generado: {}".format(destino))


def main():
    parser = argparse.ArgumentParser(description="Captura y análisis de Bicing con Spark")
    parser.add_argument("modo", choices=["streaming", "indicadores"])
    parser.add_argument("--una-vez", action="store_true", help="Procesa un micro-lote y termina")
    args = parser.parse_args()
    if args.una_vez and args.modo != "streaming":
        parser.error("--una-vez se usa en modo streaming")

    from pyspark.sql import SparkSession

    spark = (SparkSession.builder.appName("Bicing_Evaluacion_B_" + args.modo)
             .config("spark.sql.session.timeZone", "UTC")
             .config("spark.sql.shuffle.partitions", "3").getOrCreate())
    spark.sparkContext.setLogLevel("ERROR")
    try:
        if args.modo == "streaming":
            capturar(spark, DIRECTORIO, args.una_vez)
        else:
            calcular(spark, DIRECTORIO)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
