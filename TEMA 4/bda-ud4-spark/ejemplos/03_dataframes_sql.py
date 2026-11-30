"""UD4.3: filtros, expresiones, agregaciones, joins, SQL y ventanas con Spark 4.3.
Ejecutar con spark-submit --master local[2] /opt/spark/work/03_dataframes_sql.py
Los CSV deben estar montados en /opt/spark/work, como en los apartados 4.1/4.2.
"""
from pyspark.sql import SparkSession, Window
from pyspark.sql import functions as F
from pyspark.sql.types import StructType, StructField, StringType, IntegerType, DoubleType

BASE = "/opt/spark/work/"
spark = (SparkSession.builder.appName("BDA-UD4-03-DataFrames-SQL")
         .master("local[2]").getOrCreate())
spark.sparkContext.setLogLevel("WARN")

esquema_ventas = StructType([
    StructField("id_venta", StringType(), False),
    StructField("fecha", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("producto", StringType(), True),
    StructField("unidades", IntegerType(), True),
    StructField("precio_unitario", DoubleType(), True),
    StructField("tienda", StringType(), True),
])

ventas = spark.read.option("header", True).schema(esquema_ventas).csv(BASE + "ventas_ud4.csv")
catalogo = spark.read.option("header", True).option("inferSchema", True).csv(BASE + "catalogo_ud4.csv")
tiendas = spark.read.option("header", True).csv(BASE + "tiendas_ud4.csv")

print("01 REGISTROS:", ventas.count(), "CATALOGO:", catalogo.count(), "TIENDAS:", tiendas.count())

# Columnas calculadas; no cambia el DataFrame original.
ventas_importe = (ventas.withColumn("fecha", F.to_date("fecha", "yyyy-MM-dd"))
                  .withColumn("importe", F.round(F.col("unidades") * F.col("precio_unitario"), 2)))

print("02 FILTRO: Informatica y al menos 2 unidades")
(ventas_importe.filter((F.col("categoria") == "Informatica") & (F.col("unidades") >= 2))
 .select("id_venta", "producto", "unidades", "importe")
 .orderBy("id_venta").show(truncate=False))

print("03 AGREGACION POR CATEGORIA")
por_categoria = (ventas_importe.groupBy("categoria")
                 .agg(F.count("*").alias("operaciones"),
                      F.sum("unidades").alias("unidades_vendidas"),
                      F.round(F.sum("importe"), 2).alias("facturacion"))
                 .orderBy("categoria"))
por_categoria.show(truncate=False)

print("04 AGREGACION POR TIENDA")
(ventas_importe.groupBy("tienda")
 .agg(F.round(F.sum("importe"), 2).alias("facturacion"))
 .orderBy(F.desc("facturacion"), "tienda").show(truncate=False))

print("05 JOIN INTERNO: ventas enriquecidas con proveedor")
enriquecidas = ventas_importe.join(catalogo, on="producto", how="inner")
(enriquecidas.select("id_venta", "producto", "proveedor", "importe")
 .orderBy("id_venta").show(10, truncate=False))
print("REGISTROS JOIN:", enriquecidas.count())

print("06 LEFT ANTI: productos sin ventas")
(catalogo.join(ventas.select("producto").distinct(), on="producto", how="left_anti")
 .select("producto").orderBy("producto").show(truncate=False))

print("07 LEFT JOIN: tiendas incluso sin ventas")
(tiendas.join(ventas_importe.groupBy("tienda")
              .agg(F.round(F.sum("importe"), 2).alias("facturacion")),
              on="tienda", how="left")
 .select("tienda", F.coalesce("facturacion", F.lit(0.0)).alias("facturacion"))
 .orderBy("tienda").show(truncate=False))

print("08 SQL: facturacion por categoria")
ventas_importe.createOrReplaceTempView("ventas_analiticas")
catalogo.createOrReplaceTempView("catalogo")
resultado_sql = spark.sql("""
    SELECT categoria, COUNT(*) AS operaciones,
           ROUND(SUM(importe), 2) AS facturacion
    FROM ventas_analiticas
    GROUP BY categoria
    HAVING SUM(importe) >= 400
    ORDER BY facturacion DESC
""")
resultado_sql.show(truncate=False)

print("09 SQL JOIN: ventas por proveedor")
spark.sql("""
    SELECT c.proveedor, ROUND(SUM(v.importe), 2) AS facturacion
    FROM ventas_analiticas v
    INNER JOIN catalogo c ON v.producto = c.producto
    GROUP BY c.proveedor
    ORDER BY facturacion DESC, c.proveedor
""").show(truncate=False)

print("10 VENTANA: ranking de productos por importe total")
por_producto = (ventas_importe.groupBy("producto")
                .agg(F.round(F.sum("importe"), 2).alias("facturacion")))
ventana = Window.orderBy(F.desc("facturacion"), "producto")
(por_producto.withColumn("posicion", F.row_number().over(ventana))
 .select("posicion", "producto", "facturacion")
 .orderBy("posicion").show(truncate=False))

# Útil en 4.4 para estudiar el plan. No sustituye la ejecución en Spark UI.
print("11 PLAN DE LA AGREGACION")
por_categoria.explain(mode="formatted")

# Mantener viva la aplicación para inspeccionar Spark UI.
# spark-submit puede no transmitir la entrada estándar al proceso Python;
# por eso no utilizamos input() ni sys.stdin.isatty().
# La señal de finalización es un archivo temporal dentro del contenedor.
from pathlib import Path
import time

SENAL_FIN = Path("/tmp/bda_ud4_finalizar_spark_ui")
SENAL_FIN.unlink(missing_ok=True)  # Evitar una señal residual anterior.

try:
    print("\nAPLICACIÓN EN ESPERA: Spark UI en http://localhost:4040", flush=True)
    print("Desde OTRA terminal, finaliza con:", flush=True)
    print("docker compose exec spark-local touch /tmp/bda_ud4_finalizar_spark_ui", flush=True)
    while not SENAL_FIN.exists():
        time.sleep(1)
finally:
    SENAL_FIN.unlink(missing_ok=True)
    spark.stop()