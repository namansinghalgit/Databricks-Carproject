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
# MAGIC # CREATING DIMENSION branch

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`

# COMMAND ----------

df_src = spark.sql("SELECT DISTINCT branch_id, Branch_name FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`")

# COMMAND ----------

display(df_src)

# COMMAND ----------

# MAGIC %md
# MAGIC # FETCH RELATIVE COLUMNS

# COMMAND ----------

 df_sink = spark.sql("SELECT 1 as dim_branch_key, branch_id, branch_name FROM parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales` WHERE 1=0")

# COMMAND ----------

# MAGIC %md
# MAGIC # DIM_branch SINK - INITIAL AND INCREMENTAL

# COMMAND ----------

# MAGIC %md
# MAGIC Just bring the schema if table not exists

# COMMAND ----------

if spark.catalog.tableExists('cars_catalog.gold.dim_branch'):
  df_sink = spark.sql("SELECT dim_branch_key, branch_id, branch_name FROM cars_catalog.gold.dim_branch")
                      #parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`
                      
else:  
  df_sink = spark.sql("SELECT 1 as dim_branch_key,branch_id, branch_name FROM cars_catalog.gold.dim_branch WHERE 1=0")
                      #parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`
                       

display(df_sink)

# COMMAND ----------

# MAGIC %md
# MAGIC # Bringing already existing records

# COMMAND ----------

df_filter = df_src.join(df_sink, df_src['Branch_ID'] == df_sink['Branch_ID'], how='left').select(df_src['Branch_ID'], df_src['Branch_name'], df_sink['dim_branch_key'])
display(df_filter)

# COMMAND ----------

# MAGIC %md
# MAGIC # Filtering new records and old records

# COMMAND ----------

# MAGIC %md
# MAGIC #  df_filter_old

# COMMAND ----------

df_filter_old = df_filter.filter(col('dim_branch_key').isNotNull())
display(df_filter_old)

# COMMAND ----------

# MAGIC %md
# MAGIC # df_filter_new

# COMMAND ----------

df_filter_new = df_filter.filter(col('dim_branch_key').isNull()).select(df_filter['branch_Id'], df_filter['branch_name'])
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
    max_value_df = spark.sql("SELECT MAX(dim_branch_key) FROM cars_catalog.gold.dim_branch")
    max_value = max_value_df.collect()[0][0]+1



# COMMAND ----------

# MAGIC %md
# MAGIC **Create Surrogate key column and add the max surrogate key**

# COMMAND ----------

df_filter_new = df_filter_new.withColumn('dim_branch_key', max_value+monotonically_increasing_id())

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

if spark.catalog.tableExists("cars_catalog.gold.dim_branch"):
    delta_tbl = DeltaTable.forPath(spark, "abfss://gold@strgdbtprj.dfs.core.windows.net/dim_branch")
    delta_tbl.alias("trg").merge(df_final.alias("src"), "trg.dim_branch_key = src.dim_branch_key")\
                            .whenMatchedUpdateAll()\
                            .whenNotMatchedInsertAll()\
                            .execute() 

#Initail Fun    
else:
    df_final.write.format("delta")\
                    .mode("overwrite")\
                    .option("path","abfss://gold@strgdbtprj.dfs.core.windows.net/dim_branch")\
                    .saveAsTable("cars_catalog.gold.dim_branch")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.dim_branch

# COMMAND ----------


