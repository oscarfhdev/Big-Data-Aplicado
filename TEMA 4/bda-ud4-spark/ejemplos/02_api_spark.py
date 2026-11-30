"""UD4.2 - PySpark 4.3.0. Ejercicio guiado con CSV local compartido."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (
    StructType, StructField, StringType, IntegerType, DoubleType
)

spark = (SparkSession.builder
    .appName("BDA-UD4-02-API")
    .master("local[2]")
    .getOrCreate())

esquema = StructType([
    StructField("id_venta", StringType(), False),
    StructField("fecha", StringType(), True),
    StructField("categoria", StringType(), True),
    StructField("producto", StringType(), True),
    StructField("unidades", IntegerType(), True),
    StructField("precio_unitario", DoubleType(), True),
    StructField("tienda", StringType(), True),
])

df = (spark.read
    .option("header", True)
    .schema(esquema)
    .csv("/opt/spark/work/ventas_ud4.csv"))

print("VERSION:", spark.version)
print("MODO:", spark.sparkContext.master)
print("REGISTROS:", df.count())
df.printSchema()

calculadas = df.withColumn(
    "importe", F.round(F.col("unidades") * F.col("precio_unitario"), 2)
)

calculadas.select("id_venta", "categoria", "importe").orderBy("id_venta").show(10, truncate=False)

print("VENTAS_INFORMATICA:", calculadas.filter(F.col("categoria") == "Informatica").count())
print("IMPORTE_TOTAL:", round(calculadas.agg(F.sum("importe").alias("total")).first()["total"], 2))

calculadas.createOrReplaceTempView("ventas")
resultado_sql = spark.sql("""
    SELECT categoria, COUNT(*) AS operaciones,
           ROUND(SUM(importe), 2) AS importe_total
    FROM ventas
    GROUP BY categoria
    ORDER BY categoria
""")
resultado_sql.show(truncate=False)

print("PARTICIONES_ORIGEN:", df.rdd.getNumPartitions())
spark.stop()