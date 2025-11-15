# Databricks notebook source
# MAGIC %md
# MAGIC # CREATE FLAG PRAM

# COMMAND ----------

from pyspark.sql.functions import *
from pyspark.sql.types import *

# COMMAND ----------

dbutils.widgets.text('incremental_flag','0')

# COMMAND ----------

incremental_flag = dbutils.widgets.get("incremental_flag")
display(incremental_flag)

# COMMAND ----------

# MAGIC %md
# MAGIC # CREATING DIMENSION MODEL

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`

# COMMAND ----------

df_src = spark.sql("SELECT model_id, model_category FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`")

# COMMAND ----------

display(df_src)

# COMMAND ----------

# MAGIC %md
# MAGIC # FETCH RELATIVE COLUMNS

# COMMAND ----------

 df_sink = spark.sql("SELECT 1 as dim_model_key, model_id, model_category FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales` WHERE 1=0")

# COMMAND ----------

# MAGIC %md
# MAGIC # DIM_MODEL SINK - INITIAL AND INCREMENTAL

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_model'):
  df_sink = spark.sql("SELECT dim_model_key, model_id, model_category FROM cars_catalog.gold.dim_model")
                      #parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`
                      
else:  
  df_sink = spark.sql("SELECT 1 as dim_model_key, model_id, model_category FROM cars_catalog.gold.dim_model WHERE 1=0")

display(df_sink)

# COMMAND ----------

# MAGIC %md
# MAGIC # Bringing already existing records

# COMMAND ----------

df_filter = df_src.join(df_sink, df_src['Model_ID'] == df_sink['Model_ID'], how='left').select(df_src['Model_Id'], df_src['model_category'], df_sink['dim_model_key'])
display(df_filter)

# COMMAND ----------

# MAGIC %md
# MAGIC # Filtering new records and old records

# COMMAND ----------

# MAGIC %md
# MAGIC #  df_filter_old

# COMMAND ----------

df_filter_old = df_filter.filter(col('dim_model_key').isNotNull())
display(df_filter_old)

# COMMAND ----------

# MAGIC %md
# MAGIC # df_filter_new

# COMMAND ----------

df_filter_new = df_filter.filter(col('dim_model_key').isNull()).select(df_filter['Model_Id'], df_filter['model_category'])
display(df_filter_new)

# COMMAND ----------

# MAGIC %md 
# MAGIC ### Create Surrogate Key

# COMMAND ----------

# MAGIC %md
# MAGIC # **Fetch the max Surrogate key from existing table**

# COMMAND ----------

if (incremental_flag == '0'):
    max_value = 1
else:
    max_value_df = spark.sql("SELECT MAX(dim_model_key) FROM cars_catalog.gold.dim_model")
    max_value = max_value_df.collect()[0][0]+1



# COMMAND ----------

# MAGIC %md
# MAGIC **Create Surrogate key column and add the max surrogate key**

# COMMAND ----------

df_filter_new = df_filter_new.withColumn('dim_model_key', max_value+monotonically_increasing_id())

# COMMAND ----------

display(df_filter_new)

# COMMAND ----------

# MAGIC %md
# MAGIC ### Create Final DF - df_filter_old + df_filter_new

# COMMAND ----------

df_final = df_filter_old.union(df_filter_new)
display(df_final)

# COMMAND ----------

# MAGIC %md
# MAGIC # SCE TYPE - 1 (UPSERT)

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

if spark.catalog.tableExists("cars_catalog.gold.dim_model"):
    delta_tbl = DeltaTable.forPath(spark, "abfss://gold@strgdbtprj.dfs.core.windows.net/dim_model")
    delta_tbl.alias("trg").merge(df_final.alias("src"), "trg.dim_model_key = src.dim_model_key")\
                            .whenMatchedUpdateAll()\
                            .whenNotMatchedInsertAll()\
                            .execute() 

#Initail Fun    
else:
    df_final.write.format("delta")\
                    .mode("overwrite")\
                    .option("path","abfss://gold@strgdbtprj.dfs.core.windows.net/dim_model")\
                    .saveAsTable("cars_catalog.gold.dim_model")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_model

# COMMAND ----------


