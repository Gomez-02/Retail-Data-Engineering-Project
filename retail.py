# Databricks notebook source
dbutils.fs.mount(
  source = "wasbs://retail@pocstoragegomez.blob.core.windows.net",
  mount_point = "/mnt/retailgomez",
  extra_configs = {"fs.azure.account.key.pocstoragegomez.blob.core.windows.net":"KEY"})


# COMMAND ----------

storage_account = "pocstoragegomez"
container = "retail"

spark.conf.set(
    "fs.azure.account.key.pocstoragegomez.blob.core.windows.net",
    "KEY"
)

df_customers = spark.read.parquet(
    "wasbs://retail@pocstoragegomez.blob.core.windows.net/bronze/customer_directory/"
)

display(df_customers)



# COMMAND ----------

# Storage details
storage_account = "pocstoragegomez"
container = "retail"

# Storage Account Key
spark.conf.set(
    f"fs.azure.account.key.{storage_account}.blob.core.windows.net",
    "KEY"
)

print("========== ROOT ==========")
display(dbutils.fs.ls(f"wasbs://{container}@{storage_account}.blob.core.windows.net/"))

print("========== BRONZE ==========")
display(dbutils.fs.ls(f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/"))

print("========== SILVER ==========")
display(dbutils.fs.ls(f"wasbs://{container}@{storage_account}.blob.core.windows.net/silver/"))

print("========== GOLD ==========")
display(dbutils.fs.ls(f"wasbs://{container}@{storage_account}.blob.core.windows.net/gold/"))

print("========== BRONZE ==========")
display(dbutils.fs.ls(f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/transaction"))



# COMMAND ----------

df_transactions = spark.read.parquet(
    f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/transaction/"
)
df_products = spark.read.parquet(
    f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/product/"
)

df_stores = spark.read.parquet(
    f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/store/"
)

df_customers = spark.read.parquet(
    f"wasbs://{container}@{storage_account}.blob.core.windows.net/bronze/customer_directory/manish040596/azure-data-engineer---multi-source/refs/heads/main/"
)

display(df_customers)

# COMMAND ----------

display(df_transactions)

# COMMAND ----------

from pyspark.sql.functions import col

# Convert types and clean data
df_transactions = df_transactions.select(
    col("transaction_id").cast("int"),
    col("customer_id").cast("int"),
    col("product_id").cast("int"),
    col("store_id").cast("int"),
    col("quantity").cast("int"),
    col("transaction_date").cast("date")
)

df_products = df_products.select(
    col("product_id").cast("int"),
    col("product_name"),
    col("category"),
    col("price").cast("double")
)

df_stores = df_stores.select(
    col("store_id").cast("int"),
    col("store_name"),
    col("location")
)

df_customers = df_customers.select(
    "customer_id", "first_name", "last_name", "email", "city", "registration_date"
).dropDuplicates(["customer_id"])


# COMMAND ----------

df_silver = df_transactions \
    .join(df_customers, "customer_id") \
    .join(df_products, "product_id") \
    .join(df_stores, "store_id") \
    .withColumn("total_amount", col("quantity") * col("price"))

# COMMAND ----------

display(df_silver)

# COMMAND ----------

silver_path = f"wasbs://{container}@{storage_account}.blob.core.windows.net/silver/"

df_silver.write.mode("overwrite").format("delta").save(silver_path)

# COMMAND ----------

storage_account = "pocstoragegomez"
container = "retail"

spark.conf.set(
    f"fs.azure.account.key.{storage_account}.blob.core.windows.net",
    "KEY"
)

# COMMAND ----------

from pyspark.sql.functions import col

df_silver = df_transactions \
    .join(df_customers, "customer_id") \
    .join(df_products, "product_id") \
    .join(df_stores, "store_id") \
    .withColumn("total_amount", col("quantity") * col("price"))

display(df_silver)

# COMMAND ----------

storage_account = "pocstoragegomez"
container = "retail"

silver_path = f"wasbs://{container}@{storage_account}.blob.core.windows.net/silver/"

df_silver.write \
    .mode("overwrite") \
    .format("delta") \
    .save(silver_path)

# COMMAND ----------

silver_df = spark.read.format("delta").load(silver_path)

display(silver_df)

# COMMAND ----------

silver_path = f"wasbs://{container}@{storage_account}.blob.core.windows.net/silver/"

silver_df = spark.read.format("delta").load(silver_path)

display(silver_df)

# COMMAND ----------

from pyspark.sql.functions import sum, countDistinct, avg

gold_df = silver_df.groupBy(
    "transaction_date",
    "product_id",
    "product_name",
    "category",
    "store_id",
    "store_name",
    "location"
).agg(
    sum("quantity").alias("total_quantity_sold"),
    sum("total_amount").alias("total_sales_amount"),
    countDistinct("transaction_id").alias("number_of_transactions"),
    avg("total_amount").alias("average_transaction_value")
)

display(gold_df)

# COMMAND ----------

gold_path = f"wasbs://{container}@{storage_account}.blob.core.windows.net/gold/"

gold_df.write \
    .mode("overwrite") \
    .format("delta") \
    .save(gold_path)

# COMMAND ----------

gold_df_read = spark.read.format("delta").load(gold_path)

display(gold_df_read)

# COMMAND ----------

gold_df.write \
    .mode("overwrite") \
    .saveAsTable("retail_gold_sales_summary")

# COMMAND ----------


gold_df = spark.read.format("delta").load(
    f"wasbs://{container}@{storage_account}.blob.core.windows.net/gold/"
)

display(gold_df)

# COMMAND ----------

gold_df.write.mode("overwrite").saveAsTable("retail_gold_sales_summary")

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT * FROM retail_gold_sales_summary;