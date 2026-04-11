import os
import sys
import glob
from pyspark.sql import SparkSession


def main():
    # 1. Configuración de Spark
    spark = SparkSession.builder \
        .appName("BitcoinBigDataExpert") \
        .config("spark.driver.memory", "4g") \
        .config("spark.executor.memory", "8g") \
        .getOrCreate()

    # 2. Gestión de Paths
    current_dir = os.path.dirname(os.path.abspath(__file__))
    project_root: str = os.path.dirname(current_dir)
    sys.path.insert(0, project_root)
    sys.path.insert(0, current_dir)

    path_bronze_dir = os.path.join(project_root, 'data', 'bronze')
    path_silver = os.path.join(project_root, "data", "silver")

    # 3. Importación del procesador
    from src.silverProcessor import processToSilver

    # --- LA CLAVE NUCLEAR ---
    # Obtenemos las rutas de los archivos .dat usando Python nativo
    archivos = glob.glob(os.path.join(path_bronze_dir, "blk*.dat"))

    if not archivos:
        print(f"ERROR: No hay archivos en {path_bronze_dir}")
        return

    # Creamos un RDD de cadenas (strings). Java solo mueve las rutas.
    rdd_paths = spark.sparkContext.parallelize(archivos, numSlices=len(archivos))

    # Pasamos el RDD de rutas al procesador
    processToSilver(rdd_paths, path_silver, spark)

    print("--- PROCESO FINALIZADO CON ÉXITO ---")
    spark.stop()


if __name__ == "__main__":
    main()