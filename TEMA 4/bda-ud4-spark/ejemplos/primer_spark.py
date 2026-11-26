from pyspark.sql import SparkSession

# En modo local, Spark usa dos hilos de trabajo del mismo equipo.
spark = (
    SparkSession.builder
    .appName("BDA-UD4-Primer-ejemplo")
    .master("local[2]")
    .getOrCreate()
)

ventas = [
    ("Portatil", 2, 850.0),
    ("Monitor", 3, 180.0),
    ("Teclado", 5, 35.0),
]

# Estas operaciones con DataFrames se explicarán en 4.2 y 4.3.
df = spark.createDataFrame(ventas, ["producto", "unidades", "precio"])

print("VERSION_SPARK:", spark.version)
print("MODO_EJECUCION:", spark.sparkContext.master)
df.show(truncate=False)
print("NUMERO_REGISTROS:", df.count())

spark.stop()