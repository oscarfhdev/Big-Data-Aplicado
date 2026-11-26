from pyspark.sql import functions as F
from pyspark.sql import SparkSession

spark = (
    SparkSession.builder
    .appName("BDA-UD4-Primer-ejemplo")
    .master("local[2]")
    .getOrCreate()
)

ventas = spark.createDataFrame(
    [
        ("Informatica", 2, 800.0),
        ("Libros", 3, 18.0),
        ("Informatica", 1, 500.0),
        ("Libros", 2, 20.0),
    ],
    ["categoria", "unidades", "precio_unitario"]
)

# Transformaciones: definen el cálculo.
ventas_validas = ventas.filter(F.col("unidades") > 0)
resumen = (
    ventas_validas
    .withColumn("importe", F.col("unidades") * F.col("precio_unitario"))
    .groupBy("categoria")
    .agg(F.round(F.sum("importe"), 2).alias("ventas_euros"))
)

# Acción: solicita el resultado.
resumen.show()

# En el modo local, terminar la sesión al acabar los ejemplos.
spark.stop()