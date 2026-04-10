from pyspark.sql import SparkSession
from pyspark.sql.functions import col, count, avg, when, trim
import pandas as pd
import matplotlib.pyplot as plt

# Crear sesión Spark
spark = SparkSession.builder \
    .appName("TelcoChurnBatchAnalysis") \
    .getOrCreate()

spark.sparkContext.setLogLevel("WARN")

# Ruta del archivo CSV
file_path = "/media/sf_data/Telco-Customer-Churn.csv"

# Cargar dataset
df = spark.read.csv(file_path, header=True, inferSchema=True)

print("\n=== Primeras filas del dataset ===")
df.show(5, truncate=False)

print("\n=== Esquema original ===")
df.printSchema()

# Limpieza básica
# TotalCharges a veces viene como string o con espacios vacíos
df = df.withColumn("TotalCharges", trim(col("TotalCharges")))
df = df.withColumn(
    "TotalCharges",
    when(col("TotalCharges") == "", None).otherwise(col("TotalCharges"))
)
df = df.withColumn("TotalCharges", col("TotalCharges").cast("double"))

# Eliminar nulos en columnas clave
df_clean = df.na.drop(subset=["TotalCharges", "tenure", "MonthlyCharges", "Churn"])

print("\n=== Esquema después de limpieza ===")
df_clean.printSchema()

print("\n=== Conteo total de registros limpios ===")
print(df_clean.count())

print("\n=== Estadísticas descriptivas ===")
df_clean.select("tenure", "MonthlyCharges", "TotalCharges").describe().show()

# 1. Conteo de churn
print("\n=== Conteo de clientes por Churn ===")
churn_counts = df_clean.groupBy("Churn").count()
churn_counts.show()

# 2. Churn por tipo de contrato
print("\n=== Clientes por tipo de contrato y churn ===")
contract_churn = df_clean.groupBy("Contract", "Churn").count().orderBy("Contract", "Churn")
contract_churn.show()

# 3. Promedio de cargos mensuales por churn
print("\n=== Promedio de MonthlyCharges por Churn ===")
monthly_avg = df_clean.groupBy("Churn").agg(avg("MonthlyCharges").alias("avg_monthly_charges"))
monthly_avg.show()

# 4. Promedio de permanencia por churn
print("\n=== Promedio de tenure por Churn ===")
tenure_avg = df_clean.groupBy("Churn").agg(avg("tenure").alias("avg_tenure"))
tenure_avg.show()

# 5. Churn por servicio de internet
print("\n=== Churn por tipo de servicio de internet ===")
internet_churn = df_clean.groupBy("InternetService", "Churn").count().orderBy("InternetService", "Churn")
internet_churn.show()

# Visualizaciones simples con pandas
print("\n=== Generando gráficas ===")

# Convertir resultados pequeños a pandas
churn_pd = churn_counts.toPandas()
monthly_avg_pd = monthly_avg.toPandas()
tenure_avg_pd = tenure_avg.toPandas()
contract_churn_pd = contract_churn.toPandas()

# Gráfica 1: conteo churn
plt.figure(figsize=(6, 4))
plt.bar(churn_pd["Churn"], churn_pd["count"])
plt.title("Distribución de clientes por Churn")
plt.xlabel("Churn")
plt.ylabel("Cantidad de clientes")
plt.tight_layout()
plt.savefig("grafica_churn.png")
plt.close()

# Gráfica 2: promedio MonthlyCharges por churn
plt.figure(figsize=(6, 4))
plt.bar(monthly_avg_pd["Churn"], monthly_avg_pd["avg_monthly_charges"])
plt.title("Promedio de MonthlyCharges por Churn")
plt.xlabel("Churn")
plt.ylabel("Promedio")
plt.tight_layout()
plt.savefig("grafica_monthlycharges_churn.png")
plt.close()

# Gráfica 3: promedio tenure por churn
plt.figure(figsize=(6, 4))
plt.bar(tenure_avg_pd["Churn"], tenure_avg_pd["avg_tenure"])
plt.title("Promedio de permanencia (tenure) por Churn")
plt.xlabel("Churn")
plt.ylabel("Promedio de meses")
plt.tight_layout()
plt.savefig("grafica_tenure_churn.png")
plt.close()

print("Gráficas guardadas como:")
print("- grafica_churn.png")
print("- grafica_monthlycharges_churn.png")
print("- grafica_tenure_churn.png")

spark.stop()