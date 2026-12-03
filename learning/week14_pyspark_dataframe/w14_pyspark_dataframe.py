# Databricks notebook source
# Cell 1 – List files in landing zone
base = "/Volumes/retail_dw/bronze/landing/dummyjson"

for sub in ["products", "users", "carts"]:
    files = dbutils.fs.ls(f"{base}/{sub}")
    print(f"{sub}: {len(files)} file(s)")
    for f in files:
        print("   ", f.name, f"{f.size:,} bytes")

# COMMAND ----------

# Cell 2 – Read products JSON Lines into a DataFrame
from pyspark.sql import functions as F

products_raw = (
    spark.read.json(f"{base}/products")                          # đọc cả thư mục
         .select("*", F.col("_metadata.file_path").alias("_source_file"))
)

products_raw.printSchema()

# COMMAND ----------

# Cell 3 – Row counts per file + sample rows
print("Total rows:", products_raw.count())

products_raw.groupBy("_source_file").count().show(truncate=False)

display(products_raw.select("id", "title", "category", "price", "stock", "brand").limit(5))

# COMMAND ----------

# Cell 4 – Top-level columns
print(products_raw.columns)

# COMMAND ----------

# Cell 5 – Shape raw products into a Silver-like DataFrame
products_silver = (
    products_raw
    .select(
        F.col("id").cast("int").alias("product_id"),
        F.col("title").alias("product_name"),
        "category",
        "brand",
        F.col("price").cast("decimal(10,2)").alias("price"),
        F.col("discountPercentage").cast("decimal(5,2)").alias("discount_pct"),
        F.col("rating").cast("decimal(3,2)").alias("rating"),
        F.col("stock").cast("int").alias("stock"),
        F.col("dimensions.width").alias("width_cm"),
        F.size("tags").alias("tag_count"),
        F.size("reviews").alias("review_count"),
        F.col("_extracted_at").alias("_extracted_at_raw"),               # as inferred (likely string)
        F.to_timestamp("_extracted_at").alias("_extracted_at"),          # proper timestamp
        F.to_timestamp(
            F.regexp_extract("_source_file", r"_(\d{8}_\d{6})\.json$", 1),
            "yyyyMMdd_HHmmss",
        ).alias("_file_ts"),                                             # from file name, for comparison
        "_source_file",
    )
)

products_silver.printSchema()
display(
    products_silver
    .select("product_id", "price", "_extracted_at_raw", "_extracted_at", "_file_ts")
    .orderBy("product_id", "_extracted_at")
    .limit(6)
)

# COMMAND ----------

# Cell 6 – Null count per column
null_counts = products_silver.select([
    F.count(F.when(F.col(c).isNull(), 1)).alias(c)
    for c in products_silver.columns
])
display(null_counts)

# COMMAND ----------

# Cell 7 – Fill null brand + price band with when/otherwise
products_clean = (
    products_silver
    .drop("_extracted_at_raw", "_file_ts")                       # helper columns no longer needed
    .withColumn("brand", F.coalesce(F.col("brand"), F.lit("Unknown")))
    .withColumn(
        "price_band",
        F.when(F.col("price") < 20,  "Low")
         .when(F.col("price") < 100, "Mid")
         .otherwise("High"),
    )
)

display(products_clean.groupBy("price_band").count().orderBy("price_band"))
display(
    products_clean.filter(F.col("brand") == "Unknown")
    .select("product_id", "product_name", "category", "brand")
    .orderBy("product_id")
    .limit(5)
)

# COMMAND ----------

# Cell 8 – Rebuild age_group for users (align thresholds with your dbt model)
users_raw = spark.read.json(f"{base}/users")

users_age = (
    users_raw
    .select(
        F.col("id").cast("int").alias("customer_id"),
        F.col("age").cast("int").alias("age"),
        F.col("address.city").alias("city"),
        F.to_timestamp("_extracted_at").alias("_extracted_at"),
    )
    .withColumn(
        "age_group",
        F.when(F.col("age").isNull(), "Unknown")      # check null FIRST
         .when(F.col("age") < 25, "18-24")
         .when(F.col("age") < 35, "25-34")
         .when(F.col("age") < 45, "35-44")
         .when(F.col("age") < 55, "45-54")
         .otherwise("55+"),
    )
)

print("Users rows:", users_age.count())
display(users_age.groupBy("age_group").count().orderBy("age_group"))

# COMMAND ----------

# Cell 9 – Keep the latest version of each product
from pyspark.sql import Window

w_prod = Window.partitionBy("product_id").orderBy(F.col("_extracted_at").desc())

products_latest = (
    products_clean
    .withColumn("rn", F.row_number().over(w_prod))
    .filter(F.col("rn") == 1)
    .drop("rn")
)

print(products_clean.count(), "->", products_latest.count())
display(
    products_latest.filter(F.col("product_id") <= 5)
    .select("product_id", "product_name", "price", "_extracted_at")
    .orderBy("product_id")
)

# COMMAND ----------

# Cell 10 – Same pattern for users
w_user = Window.partitionBy("customer_id").orderBy(F.col("_extracted_at").desc())

users_latest = (
    users_age
    .withColumn("rn", F.row_number().over(w_user))
    .filter("rn = 1")
    .drop("rn")
)

print(users_age.count(), "->", users_latest.count())

# customers 1-2 changed city in load 2: compare both versions vs latest
display(users_age.filter("customer_id <= 3").orderBy("customer_id", "_extracted_at"))
display(users_latest.filter("customer_id <= 3").orderBy("customer_id"))

# COMMAND ----------

# Cell 11 – How does Spark execute a window?
products_latest.explain()

# COMMAND ----------

# Cell 12 – Read carts
carts_raw = (
    spark.read.json(f"{base}/carts")
         .select("*", F.col("_metadata.file_path").alias("_source_file"))
)
carts_raw.printSchema()
carts_raw.groupBy("_source_file").count().orderBy("_source_file").show(truncate=False)

# COMMAND ----------

# Cell 13 – Latest cart version, then one row per product line
w_cart = Window.partitionBy("id").orderBy(F.col("_extracted_at").desc())

carts_latest = (
    carts_raw
    .withColumn("_extracted_at", F.to_timestamp("_extracted_at"))
    .withColumn("rn", F.row_number().over(w_cart))
    .filter("rn = 1")
    .drop("rn")
)

order_lines = (
    carts_latest
    .select(
        F.col("id").cast("int").alias("order_id"),
        F.col("userId").cast("int").alias("customer_id"),
        "_extracted_at",
        F.posexplode("products").alias("pos", "item"),   # pos = 0, 1, 2 ...
    )
    .select(
        "order_id",
        "customer_id",
        (F.col("pos") + 1).alias("line_number"),          # 1-based like dbt
        F.col("item.id").cast("int").alias("product_id"),
        F.col("item.quantity").cast("int").alias("quantity"),
        F.col("item.price").cast("decimal(10,2)").alias("unit_price"),
        F.col("item.total").cast("decimal(12,2)").alias("line_total"),
        F.col("item.discountedTotal").cast("decimal(12,2)").alias("line_discounted_total"),
        "_extracted_at",
    )
)

print("Carts:", carts_latest.count(), "| Order lines:", order_lines.count())
display(order_lines.orderBy("order_id", "line_number").limit(8))

# COMMAND ----------

# Cell 14 – Which key is truly unique?
dup_prod = order_lines.groupBy("order_id", "product_id").count().filter("count > 1")
dup_line = order_lines.groupBy("order_id", "line_number").count().filter("count > 1")

print("Duplicates on order_id x product_id :", dup_prod.count())
print("Duplicates on order_id x line_number:", dup_line.count())
display(dup_prod.orderBy("order_id"))

# COMMAND ----------

# Cell 15 – dbt tables to reconcile against
for schema in ["dbt_dev_silver", "dbt_dev_gold"]:
    print(f"--- retail_dw.{schema}")
    spark.sql(f"SHOW TABLES IN retail_dw.{schema}").select("tableName").show(truncate=False)

# COMMAND ----------

# Cell 16 – Column names of the dbt tables we will reconcile against
for t in ["dbt_dev_silver.silver_order_lines", "dbt_dev_gold.fact_sales"]:
    print(t, "->", spark.table(f"retail_dw.{t}").columns)

# COMMAND ----------

# Cell 17 – Join with deduped vs NOT deduped products
n_lines = order_lines.count()
j_ok  = order_lines.join(products_latest.select("product_id", "category"), "product_id", "left").count()
j_dup = order_lines.join(products_clean.select("product_id", "category"),  "product_id", "left").count()

print("Order lines               :", n_lines)
print("Join with products_latest :", j_ok)
print("Join with products_clean  :", j_dup)

# COMMAND ----------

# Cell 18 – Enrich order lines with product & customer attributes
enriched = (
    order_lines
    .join(products_latest.select("product_id", "category", "brand", "price_band"), "product_id", "left")
    .join(users_latest.select("customer_id", "city", "age_group"), "customer_id", "left")
)

print("Enriched rows      :", enriched.count())
print("Lines w/o product  :", order_lines.join(products_latest, "product_id", "left_anti").count())
print("Lines w/o customer :", order_lines.join(users_latest, "customer_id", "left_anti").count())

enriched.explain()

# COMMAND ----------

# Cell 19 – Explicit broadcast hint, and inner vs left
from pyspark.sql.functions import broadcast

inner_b = order_lines.join(broadcast(products_latest.select("product_id", "category")), "product_id", "inner")
print("Inner + broadcast rows:", inner_b.count())
inner_b.explain()

# COMMAND ----------

# Cell 20 – Gold-style aggregation
rev_by_cat = (
    enriched.groupBy("category")
    .agg(
        F.countDistinct("order_id").alias("orders"),
        F.sum("quantity").alias("units"),
        F.sum("line_total").alias("gross_revenue"),
        F.sum("line_discounted_total").alias("net_revenue"),
    )
    .orderBy(F.desc("net_revenue"))
)
display(rev_by_cat)
display(enriched.agg(F.sum("quantity").alias("units"), F.sum("line_discounted_total").alias("net_revenue")))

# COMMAND ----------

# Cell 21 – Reconcile totals: PySpark vs dbt Silver vs dbt Gold
def totals(df, gross_col, net_col, source):
    return df.agg(
        F.count("*").alias("rows"),
        F.sum("quantity").cast("bigint").alias("units"),
        F.sum(gross_col).cast("decimal(18,2)").alias("gross"),
        F.sum(net_col).cast("decimal(18,2)").alias("net"),
    ).withColumn("source", F.lit(source))

silver_ol = spark.table("retail_dw.dbt_dev_silver.silver_order_lines")
fact      = spark.table("retail_dw.dbt_dev_gold.fact_sales")

recon = (
    totals(order_lines, "line_total", "line_discounted_total", "1. pyspark")
    .unionByName(totals(silver_ol, "gross_amount", "net_amount", "2. dbt silver"))
    .unionByName(totals(fact,      "gross_amount", "net_amount", "3. dbt gold"))
    .select("source", "rows", "units", "gross", "net")
    .orderBy("source")
)
display(recon)

# COMMAND ----------

# Cell 22 – Row-level diff on the grain (order_id, line_number)
cols = ["order_id", "line_number", "product_id", "quantity", "gross", "net"]

mine_k = order_lines.select(
    F.col("order_id").cast("int"), F.col("line_number").cast("int"),
    F.col("product_id").cast("int"), F.col("quantity").cast("int"),
    F.col("line_total").cast("decimal(12,2)").alias("gross"),
    F.col("line_discounted_total").cast("decimal(12,2)").alias("net"),
)
dbt_k = silver_ol.select(
    F.col("order_id").cast("int"), F.col("line_number").cast("int"),
    F.col("product_id").cast("int"), F.col("quantity").cast("int"),
    F.col("gross_amount").cast("decimal(12,2)").alias("gross"),
    F.col("net_amount").cast("decimal(12,2)").alias("net"),
)

only_mine = mine_k.exceptAll(dbt_k)
only_dbt  = dbt_k.exceptAll(mine_k)
print("Only in PySpark:", only_mine.count(), "| Only in dbt:", only_dbt.count())
display(only_mine.orderBy("order_id", "line_number").limit(10))
display(only_dbt.orderBy("order_id", "line_number").limit(10))

# COMMAND ----------

# Cell 23 – union (by position) vs unionByName (by name)
a = spark.createDataFrame([(1, 9.99)],  "product_id int, price double")
b = spark.createDataFrame([(10.99, 1)], "price double, product_id int")   # same columns, different order

display(a.union(b))
display(a.unionByName(b))