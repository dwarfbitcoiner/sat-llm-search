import os
from pyspark.sql import SparkSession

# Configuramos la sesión optimizada para tu máquina
spark = SparkSession.builder \
    .appName("SatoshiSearch_Sprint1") \
    .master("local[*]") \
    .config("spark.driver.memory", "4g") \
    .config("spark.executor.memory", "10g") \
    .getOrCreate()

# Verificamos que Spark ve los archivos
path_bronze = "data/01_bronze/*.dat"
print(f"🔍 Buscando bloques en: {os.path.abspath(path_bronze)}")

# En PySpark, para leer binarios se usa format("binaryFile")
df = spark.read.format("binaryFile").load(path_bronze)

print(f"📊 Número de archivos cargados: {df.count()}")
df.printSchema()

spark.stop()