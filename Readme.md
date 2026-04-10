# Análisis de Churn con Apache Spark (Batch Processing)

## Descripción

Este proyecto realiza un análisis de cancelación de clientes (churn) utilizando Apache Spark en modo batch. Se emplea el dataset Telco Customer Churn para identificar patrones en la cancelación del servicio.

## Tecnologías utilizadas

- Apache Spark
- Python (PySpark)
- Pandas
- Matplotlib

## Dataset

El dataset utilizado corresponde a Telco Customer Churn:

https://www.kaggle.com/datasets/blastchar/telco-customer-churn

## Funcionalidades

- Carga del dataset en Spark
- Limpieza de datos (manejo de valores nulos)
- Transformación de variables
- Análisis de:
  - Churn vs tenure
  - Churn vs MonthlyCharges
  - Churn vs tipo de servicio
- Generación de gráficas

## Ejecución

1. Ubicar el archivo CSV en el mismo directorio del script

2. Ejecutar el script con:

spark-submit churn_batch_spark.py

## Resultados

El script genera:

- Conteos de churn
- Promedios de variables clave
- Gráficas en formato PNG

## Autor

Saady Alberto García Galvis
