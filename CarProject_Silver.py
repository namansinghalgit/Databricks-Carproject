# Databricks notebook source
# MAGIC %md
# MAGIC # DATA READING

# COMMAND ----------

df = spark.read.format("parquet")\
                .option("inferSchema", "true")\
                .load("abfss://bronze@strgdbtprj.dfs.core.windows.net/rawdata/")

# COMMAND ----------

display(df)

# COMMAND ----------

# MAGIC %md
# MAGIC # **DATA TRANSFORMATION**

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

df = df.withColumn("model_category", (split(col("Model_ID"), "-")[0]))

# COMMAND ----------

df = df.withColumn("RevPerUnit", col('Revenue')/col('Units_Sold'))

# COMMAND ----------

# MAGIC %md 
# MAGIC # AD-HOC

# COMMAND ----------

display(df)

# COMMAND ----------

df.groupBy('YEAR','Branch_name').agg(sum('Units_Sold').alias("Total_Units_Sold")).sort('YEAR','Total_Units_Sold',ascending=[1,0]).display()

# COMMAND ----------

# MAGIC %md
# MAGIC # DATA WRITING

# COMMAND ----------

df.write.format("parquet")\
                .mode("overwrite")\
                .option("path", "abfss://silver@strgdbtprj.dfs.core.windows.net/carsales")\
                .save()

# COMMAND ----------

df_carsales = spark.read.format("parquet")\
                        .option("path", "abfss://silver@strgdbtprj.dfs.core.windows.net/carsales")\
                        .load()

# COMMAND ----------

display(df_carsales)

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`

# COMMAND ----------


