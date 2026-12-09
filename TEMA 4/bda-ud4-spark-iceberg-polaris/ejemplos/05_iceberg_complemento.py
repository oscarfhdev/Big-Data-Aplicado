"""UD4.5 · Apache Iceberg 1.12.0 + Spark 4.1.1 (NO Spark 4.3).

La secuencia crea la tabla de demostración, registra el snapshot inicial,
inserta una venta, muestra los metadatos y lee ambos estados. Arrancar con
spark-submit y la configuración del apartado 8.3.
"""
from decimal import Decimal
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.types import (StructType, StructField, StringType, DateType,
                               IntegerType, DecimalType)

spark = (SparkSession.builder
         .appName("BDA-UD4-05-Iceberg-Snapshots")
         .master("local[2]")
         .config("spark.sql.shuffle.partitions", "4")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

try:
    print("Spark:", spark.version)
    if not spark.version.startswith("4.1."):
        raise RuntimeError(
            "Este ejercicio requiere Spark 4.1.x y el runtime Iceberg 4.1. "
            "Ejecuta el servicio spark-iceberg, no spark-local 4.3."
        )

    schema = StructType([
        StructField("id_venta", StringType(), False),
        StructField("fecha", DateType(), True),
        StructField("categoria", StringType(), True),
        StructField("producto", StringType(), True),
        StructField("unidades", IntegerType(), True),
        StructField("precio_unitario", DecimalType(12, 2), True),
        StructField("tienda", StringType(), True),
    ])
    origen = (spark.read.option("header", True)
              .schema(schema).csv("/opt/spark/work/ventas_ud4.csv")
              .withColumn("importe", F.col("unidades") * F.col("precio_unitario")))
    origen.createOrReplaceTempView("ventas_origen")
    assert origen.count() == 10, "El CSV debe contener 10 ventas."

    print("\n1. CREAR TABLA Y PRIMER SNAPSHOT")
    spark.sql("CREATE NAMESPACE IF NOT EXISTS local.bda")
    # SOLO PARA REPETIR LA DEMOSTRACIÓN; NO USAR EN TABLAS REALES.
    spark.sql("DROP TABLE IF EXISTS local.bda.ventas")
    spark.sql("CREATE TABLE local.bda.ventas USING iceberg AS SELECT * FROM ventas_origen")

    inicial = spark.sql("""SELECT COUNT(*) AS filas, SUM(importe) AS facturacion
                           FROM local.bda.ventas""")
    inicial.show()
    snap_inicial = spark.sql("""
        SELECT snapshot_id, committed_at, operation
        FROM local.bda.ventas.snapshots
    """)
    snap_inicial.show(truncate=False)
    primera = snap_inicial.first()["snapshot_id"]
    print("SNAPSHOT INICIAL:", primera)

    print("\n2. INSERTAR UNA VENTA ADICIONAL: NUEVO COMMIT")
    # Copia de los valores de V004 (90 euros), con un nuevo ID.
    spark.sql("""
        INSERT INTO local.bda.ventas
        SELECT 'V011', fecha, categoria, producto,
               unidades, precio_unitario, tienda, importe
        FROM ventas_origen WHERE id_venta = 'V004'
    """)
    print("ESTADO ACTUAL DE LA TABLA:")
    spark.sql("""SELECT COUNT(*) AS filas, SUM(importe) AS facturacion
                 FROM local.bda.ventas""").show()

    print("\n3. METADATOS: DOS SNAPSHOTS Y SU HISTORIAL")
    spark.sql("""SELECT committed_at, snapshot_id, parent_id, operation
                 FROM local.bda.ventas.snapshots
                 ORDER BY committed_at""").show(truncate=False)
    spark.sql("""SELECT made_current_at, snapshot_id, is_current_ancestor
                 FROM local.bda.ventas.history
                 ORDER BY made_current_at""").show(truncate=False)

    print("\n4. FICHEROS ACTIVOS EN EL SNAPSHOT ACTUAL")
    spark.sql("""SELECT file_path, file_format, record_count
                 FROM local.bda.ventas.files""").show(truncate=False)
    print("Los identificadores y nombres de ficheros varian entre ejecuciones.")

    print("\n5. TIME TRAVEL: LEER EL SNAPSHOT ANTERIOR")
    historico = spark.sql(f"""
        SELECT COUNT(*) AS filas, SUM(importe) AS facturacion
        FROM local.bda.ventas VERSION AS OF {primera}
    """)
    historico.show()
    print("COMPARA: snapshot anterior 10 filas / 4450; actual 11 filas / 4540.")

    filas_historicas, total_historico = historico.first()
    assert filas_historicas == 10 and total_historico == Decimal("4450.00")
    filas_actuales, total_actual = spark.sql("""
        SELECT COUNT(*), SUM(importe) FROM local.bda.ventas
    """).first()
    assert filas_actuales == 11 and total_actual == Decimal("4540.00")
    print("COMPROBACIÓN FINAL CORRECTA: ambos estados son consultables.")
finally:
    spark.stop()