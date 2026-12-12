# Databricks notebook source
# /// script
# [tool.databricks.environment]
# environment_version = "6"
# ///
# MAGIC %md
# MAGIC # S04 Lab: clean the messy orders file
# MAGIC Fill in every `____`. Expected numbers are in the comments.
# MAGIC Before you start: `orders_messy.csv` is uploaded to `/Volumes/workspace/default/raw`.

# COMMAND ----------

from pyspark.sql.functions import *
path = "/Volumes/workspace/default/raw/orders_messy.csv"

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part B. Read with inferSchema

# COMMAND ----------

raw_inf = spark.read.csv(path, header=True, inferSchema=True)
raw_inf.printSchema()   # which columns are string?

# COMMAND ----------

from pyspark.sql import functions as F

raw_inf.select(
    F.try_to_timestamp(F.col("order_ts"), F.lit("yyyy-MM-dd HH:mm:ss")).alias("order_ts_custom")).show()

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part C. Read with an explicit schema

# COMMAND ----------

schema = """order_id INT, customer_id STRING, store_id STRING, order_ts STRING,
  payment_method STRING, order_status STRING, items_count INT,
  order_amount string, delivery_fee DOUBLE, discount DOUBLE"""
raw = spark.read.csv(path, header=True, schema=schema)
print(raw.count())   # 5226

# COMMAND ----------

display(raw.filter("order_amount LIKE 'Rs.%' OR order_ts LIKE '%/%'").limit(20))

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part D. Clean (rules 1 to 4)

# COMMAND ----------

pm = upper(trim(col("payment_method")))

clean = (raw.dropDuplicates()                                      # rule 1: exact duplicates
  .withColumn("payment_method",                          # rule 2
      when(pm == "UPI", "UPI").when(pm == "CARD", "Card")
      .when(pm.isin("COD", "CASH ON DELIVERY"), "Cash on Delivery")
      .when(pm == "WALLET", "Wallet").otherwise("Unknown"))
  .withColumn("order_amount",                            # rule 3
      regexp_replace("order_amount", r"Rs\.|,|\s", "").cast("decimal(10,2)"))
  .withColumn("order_ts", coalesce(                      # rule 4
      try_to_timestamp("order_ts", lit("yyyy-MM-dd HH:mm:ss")),
      try_to_timestamp("order_ts", lit("dd/MM/yyyy HH:mm")))))

print(clean.count())   # 5000

# COMMAND ----------

pm = upper(trim(col("payment_method")))

clean = (raw.dropDuplicates()                                      # rule 1: exact duplicates
  .withColumn("payment_method",                          # rule 2
      when(pm == "UPI", "UPI").when(pm == "CARD", "Card")
      .when(pm.isin("COD", "CASH ON DELIVERY"), "Cash on Delivery")
      .when(pm == "WALLET", "Wallet").otherwise("Unknown"))
  .withColumn("order_amount",                            # rule 3
      regexp_replace("order_amount", r"Rs\.|,|\s", "").cast("decimal(10,2)"))
  .withColumn("order_ts", coalesce(                      # rule 4
      to_timestamp("order_ts", lit("yyyy-MM-dd HH:mm:ss")),
      to_timestamp("order_ts", lit("dd/MM/yyyy HH:mm")))))

print(clean.count())   # 5000

# COMMAND ----------

display(clean.groupBy("payment_method").count().orderBy(desc("count")))
# UPI 3003, Card 837, Cash on Delivery 642, Wallet 518

# COMMAND ----------

# MAGIC %md
# MAGIC ## Part E. Quality rules, silver and quarantine

# COMMAND ----------

reason = concat_ws(", ",
    when(col("customer_id").isNull(), lit("missing customer_id")),
    when(col("items_count") < 0, lit("negative items_count")),
    when(col("order_ts").isNull(), lit("missing order_ts")),
    when(col("order_amount").isNull(), lit("missing order_amount")))

tagged = (clean.withColumn("order_date", to_date("order_ts"))
               .withColumn("order_month", date_format("order_ts", "yyyy-MM"))
               .withColumn("dq_reason", reason))



# COMMAND ----------

silver = tagged.filter(col("dq_reason") == "").drop("dq_reason")
quarantine = tagged.filter(col("dq_reason") != "")
silver.write.mode("overwrite").saveAsTable("workspace.default.orders_silver")
quarantine.write.mode("overwrite").saveAsTable("workspace.default.orders_quarantine")
print(silver.count(), quarantine.count())   # 4497 503

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT *
# MAGIC FROM workspace.default.orders_silver
# MAGIC

# COMMAND ----------

# MAGIC %sql
# MAGIC SELECT dq_reason, COUNT(*) AS n
# MAGIC FROM workspace.default.orders_quarantine
# MAGIC GROUP BY 1 ORDER BY 2 DESC

# COMMAND ----------

# MAGIC %md
# MAGIC ## Done?
# MAGIC Commit with the message `S04: clean messy orders to silver`.