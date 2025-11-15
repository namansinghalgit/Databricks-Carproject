# Databricks notebook source
# MAGIC %md
# MAGIC # CREATE FACT TABLE

# COMMAND ----------

# MAGIC %md
# MAGIC ***Reading silver data***

# COMMAND ----------

df_silver = spark.sql("select * from parquet.`abfss://silver@strgdbtprj.dfs.core.windows.net/carsales`")
display(df_silver)

# COMMAND ----------

# MAGIC %md
# MAGIC # Reading all the dims

# COMMAND ----------

df_dealer = spark.sql("select * from cars_catalog.gold.dim_dealer")
df_branch = spark.sql("select * from cars_catalog.gold.dim_branch")
df_model = spark.sql("select * from cars_catalog.gold.dim_model")
df_date = spark.sql("select * from cars_catalog.gold.dim_date")

# COMMAND ----------

# MAGIC %md
# MAGIC # **Bringing keys to the FACT table**

# COMMAND ----------

df_facts = df_silver.join(df_branch, df_silver['Branch_ID'] == df_branch['Branch_ID'],how='left')\
                    .join(df_dealer, df_silver['Dealer_ID'] == df_dealer['Dealer_ID'],how='left')\
                    .join(df_model, df_silver['Model_ID'] == df_model['Model_Id'],how='left')\
                    .join(df_date, df_silver['Date_ID'] == df_date['date_id'],how='left')\
                    .select(df_silver['Revenue'],df_silver['Units_Sold'],df_silver['RevPerUnit'],df_branch['dim_branch_key'],df_dealer['dim_dealer_key'],df_model['dim_model_key'],df_date['dim_date_key'])
display(df_facts)

# COMMAND ----------

# MAGIC %md
# MAGIC # Writing Fact Table

# COMMAND ----------

from delta.tables import DeltaTable

# COMMAND ----------

if spark.catalog.tableExists('factsales'):

    delatable = DeltaTable.forName(spark, "cars_catalog.gold.factsales")
    
    delatable.alias("trg").merge(df_facts.alias("src"),"trg.dim_branch_key = src.dim_branch_key and trg.dim_dealer_key = src.dim_dealer_key and trg.dim_model_key = src.dim_model_key and trg.dim_date_key = src.dim_date_key")\
                .whenMatchedUpdateAll()\
                .whenNotMatchedInsertAll()\
                .execute()
else:

    df_facts.write.format("delta")\
                .mode("overwrite")\
                .option("path","abfss://gold@strgdbtprj.dfs.core.windows.net/factsales")\
                .saveAsTable("cars_catalog.gold.factsales")

# COMMAND ----------

# MAGIC %sql
# MAGIC select * from cars_catalog.gold.factsales

# COMMAND ----------


