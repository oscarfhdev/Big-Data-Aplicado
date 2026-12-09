"""UD4.5: CSV -> controles -> Parquet -> SQL, sobre Spark 4.3.0.
Ejecutar: docker compose exec spark-local /opt/spark/bin/spark-submit \
  --master 'local[2]' /opt/spark/work/05_parquet_tablas.py

Los directorios de salida viven en el volumen Docker spark_salidas.
"""
from pathlib import Path
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BASE = "/opt/spark/work/"
SALIDA = "/opt/spark/output"
FIN = Path("/tmp/bda_ud4_finalizar_spark_ui_45")

spark = (SparkSession.builder.appName("BDA-UD4-05-Parquet-Tablas")
         .master("local[2]")
         .config("spark.sql.warehouse.dir", SALIDA + "/sql_warehouse")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    # Lectura deliberadamente controlada, como hicimos en el 4.4.
    raw = (spark.read.option("header", True).option("inferSchema", False)
           .csv(BASE + "ventas_calidad_ud4.csv"))
    sin_duplicados = raw.dropDuplicates(["id_venta"])
    tipadas = (sin_duplicados
               .withColumn("fecha_dt", F.expr("try_cast(fecha as date)"))
               .withColumn("unidades_num", F.expr("try_cast(unidades as int)"))
               .withColumn("precio_num", F.expr("try_cast(precio_unitario as decimal(12,2))")))
    valido = (F.col("id_venta").isNotNull()
              & F.col("fecha_dt").isNotNull()
              & F.col("categoria").isNotNull()
              & F.col("producto").isNotNull()
              & F.col("tienda").isNotNull()
              & F.col("unidades_num").isNotNull()
              & (F.col("unidades_num") > 0)
              & F.col("precio_num").isNotNull()
              & (F.col("precio_num") >= 0))
    ventas = (tipadas.filter(valido)
              .select("id_venta", F.col("fecha_dt").alias("fecha"),
                      "categoria", "producto", F.col("unidades_num").alias("unidades"),
                      F.col("precio_num").alias("precio_unitario"), "tienda")
              .withColumn("importe", F.col("unidades") * F.col("precio_unitario")))

    print("\n1. FILAS Y FACTURACIÓN LIMPIAS")
    print("Filas:", ventas.count())  # 10
    ventas.agg(F.sum("importe").alias("facturacion")).show()  # 4450.00

    print("\n2. ESCRIBIR PARQUET (SIN PARTICIONAR POR DIRECTORIOS)")
    ruta_simple = SALIDA + "/parquet/ventas"
    ventas.write.mode("overwrite").parquet(ruta_simple)
    leidas = spark.read.parquet(ruta_simple)
    leidas.printSchema()
    print("Filas Parquet:", leidas.count())
    leidas.groupBy("categoria").agg(F.sum("importe").alias("importe")) \
        .orderBy("categoria").show()

    print("\n3. ESCRIBIR PARQUET PARTITIONBY CATEGORÍA")
    ruta_particiones = SALIDA + "/parquet/ventas_por_categoria"
    ventas.write.mode("overwrite").partitionBy("categoria").parquet(ruta_particiones)
    particionadas = spark.read.parquet(ruta_particiones)
    particionadas.filter(F.col("categoria") == "Informatica").show()
    print("PLAN FÍSICO DEL FILTRO: BUSCA PartitionFilters")
    particionadas.filter(F.col("categoria") == "Informatica").explain("formatted")

    print("\n4. UNA VISTA TEMPORAL: SQL SOBRE ARCHIVOS PARQUET")
    leidas.createOrReplaceTempView("ventas_parquet")
    spark.sql("""SELECT categoria, COUNT(*) AS operaciones,
                       SUM(importe) AS facturacion
                FROM ventas_parquet GROUP BY categoria ORDER BY categoria""").show()

    print("\n5. UNA TABLA SQL (CATÁLOGO DE LA SESIÓN)")
    # Guardamos los ficheros en un directorio escribible; el registro del catálogo
    # NO es un Hive Metastore externo y NO está garantizado entre procesos.
    spark.sql("DROP TABLE IF EXISTS bda_ventas_gold")
    spark.sql("""CREATE TABLE bda_ventas_gold USING PARQUET
                 AS SELECT categoria, COUNT(*) AS operaciones,
                           SUM(importe) AS facturacion
                 FROM ventas_parquet GROUP BY categoria""")
    spark.sql("SELECT * FROM bda_ventas_gold ORDER BY categoria").show()
    spark.sql("SHOW TABLES").show(truncate=False)
    print("Ubicación de las salidas:", SALIDA)

    FIN.unlink(missing_ok=True)
    print("\nSpark UI: http://localhost:4040", flush=True)
    print("Para cerrar, ejecuta desde OTRA terminal:", flush=True)
    print("docker compose exec spark-local touch /tmp/bda_ud4_finalizar_spark_ui_45", flush=True)
    while not FIN.exists():
        time.sleep(1)
finally:
    FIN.unlink(missing_ok=True)
    spark.stop()