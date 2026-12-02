"""UD4.4: calidad del dato y observación de optimizaciones con Spark 4.3.0.
Ejecutar: docker compose exec spark-local /opt/spark/bin/spark-submit \
    --master 'local[2]' /opt/spark/work/04_calidad_optimizacion.py
"""
from pathlib import Path
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = "/opt/spark/work/"
SENAL_FIN = Path("/tmp/bda_ud4_finalizar_spark_ui_44")

spark = (SparkSession.builder
         .appName("BDA-UD4-04-Calidad-Optimizacion")
         .master("local[2]")
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.sql.adaptive.enabled", "true")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    # Lectura como texto: evitamos que una conversión implícita oculte datos erróneos.
    raw = (spark.read.option("header", True)
           .option("inferSchema", False)
           .csv(BASE + "ventas_calidad_ud4.csv"))
    print("\n01 - FILAS ORIGINALES:", raw.count())
    raw.printSchema()

    # Un duplicado exacto por id: V004. En datos reales, un id repetido con
    # valores diferentes necesita una regla explícita de resolución.
    print("02 - IDENTIFICADORES REPETIDOS")
    raw.groupBy("id_venta").count().filter("count > 1").show()
    sin_duplicados = raw.dropDuplicates(["id_venta"])
    print("FILAS TRAS DEDUPLICAR:", sin_duplicados.count())

    # try_cast devuelve NULL ante entradas inválidas incluso con ANSI activado.
    tipadas = (sin_duplicados
               .withColumn("fecha_dt", F.expr("try_cast(fecha as date)"))
               .withColumn("unidades_num", F.expr("try_cast(unidades as int)"))
               .withColumn("precio_num", F.expr("try_cast(precio_unitario as decimal(12,2))")))

    # Motivos de rechazo separados, para no perder la trazabilidad.
    motivo = (F.when(F.col("id_venta").isNull(), F.lit("id vacío"))
              .when(F.col("fecha_dt").isNull(), F.lit("fecha ausente/inválida"))
              .when(F.col("categoria").isNull() | F.col("producto").isNull()
                    | F.col("tienda").isNull(), F.lit("campo descriptivo vacío"))
              .when(F.col("unidades_num").isNull() | (F.col("unidades_num") <= 0),
                    F.lit("unidades ausentes/no positivas"))
              .when(F.col("precio_num").isNull() | (F.col("precio_num") < 0),
                    F.lit("precio ausente/inválido"))
              .otherwise(F.lit(None).cast("string")))
    evaluadas = tipadas.withColumn("motivo_rechazo", motivo)
    rechazadas = evaluadas.filter(F.col("motivo_rechazo").isNotNull())
    limpias = (evaluadas.filter(F.col("motivo_rechazo").isNull())
               .select("id_venta", F.col("fecha_dt").alias("fecha"),
                       "categoria", "producto", F.col("unidades_num").alias("unidades"),
                       F.col("precio_num").alias("precio_unitario"), "tienda")
               .withColumn("importe", F.col("unidades") * F.col("precio_unitario")))

    print("03 - RECHAZOS Y SUS CAUSAS")
    rechazadas.select("id_venta", "motivo_rechazo").orderBy("id_venta").show(truncate=False)
    print("FILAS RECHAZADAS:", rechazadas.count())
    print("FILAS VALIDAS:", limpias.count())
    print("TOTAL RECUPERADO:")
    limpias.agg(F.sum("importe").alias("facturacion")).show()

    print("04 - FACTURACION POR CATEGORIA")
    resumen = (limpias.groupBy("categoria")
               .agg(F.count("*").alias("operaciones"),
                    F.sum("importe").alias("facturacion"))
               .orderBy("categoria"))
    resumen.show(truncate=False)

    print("05 - PARTICIONES ANTES Y DESPUES DE REPARTITION")
    print("particiones limpias:", limpias.rdd.getNumPartitions())
    repartidas = limpias.repartition(4, "categoria")
    print("particiones tras repartition(4, categoria):", repartidas.rdd.getNumPartitions())
    repartidas.groupBy("categoria").count().show()
    reducidas = repartidas.coalesce(2)
    print("particiones tras coalesce(2):", reducidas.rdd.getNumPartitions())

    print("06 - CONFIGURACION DE SHUFFLE Y AQE")
    print("spark.sql.shuffle.partitions:", spark.conf.get("spark.sql.shuffle.partitions"))
    print("spark.sql.adaptive.enabled:", spark.conf.get("spark.sql.adaptive.enabled"))
    print("PLAN FISICO DE LA AGREGACION")
    resumen.explain(mode="formatted")

    print("07 - CACHE: MATERIALIZAR Y REUTILIZAR")
    cacheada = limpias.cache()
    print("primera accion, filas:", cacheada.count())
    cacheada.groupBy("tienda").count().show()
    cacheada.groupBy("categoria").count().show()
    print("Dejamos la cache activa para inspeccionar Storage en Spark UI.")

    SENAL_FIN.unlink(missing_ok=True)
    print("\nAPLICACION EN ESPERA: http://localhost:4040", flush=True)
    print("Desde OTRA terminal finaliza con:", flush=True)
    print("docker compose exec spark-local touch /tmp/bda_ud4_finalizar_spark_ui_44", flush=True)
    while not SENAL_FIN.exists():
        time.sleep(1)
    cacheada.unpersist()
finally:
    SENAL_FIN.unlink(missing_ok=True)
    spark.stop()