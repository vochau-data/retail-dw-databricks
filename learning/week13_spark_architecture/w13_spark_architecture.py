# Databricks notebook source
# Cell 1 - Kiểm tra Spark session
print("Spark version:", spark.version)
print("Session type :", type(spark))

# COMMAND ----------

# Cell 2 - Tạo DataFrame từ bảng fact của Project 1 (chưa đọc dữ liệu thật)
df = spark.table("retail_dw.dbt_dev_gold.fact_sales")

print(type(df))
df.printSchema()

# COMMAND ----------

# Cell 3 - Chỉ transformation: Spark chỉ ghi kế hoạch, chưa chạy
import time
from pyspark.sql import functions as F

t0 = time.time()

df_lines = (
    df.filter(F.col("quantity") >= 2)
      .select("order_id", "line_number", "product_sk", "quantity", "net_amount")
      .withColumn("amount_per_unit", F.col("net_amount") / F.col("quantity"))
)

print(f"Thời gian: {time.time() - t0:.3f} giây")

# COMMAND ----------

# Cell 4 - Cố tình gõ SAI tên cột
df_wrong = df.select("cot_khong_ton_tai")
print("Không lỗi?! df_wrong đã được tạo")

# COMMAND ----------

# Cell 5 - Action: bây giờ Spark mới thực sự chạy
t0 = time.time()
n = df_lines.count()
print(f"Số dòng quantity >= 2: {n}")
print(f"Thời gian: {time.time() - t0:.3f} giây")

# COMMAND ----------

# df_wrong.count()

# COMMAND ----------

# Cell 10 - Xem kế hoạch vật lý (physical plan) của df_lines
df_lines.explain()

# COMMAND ----------

# Cell 11 - Xem toàn bộ 4 giai đoạn của kế hoạch
df_lines.explain(mode="extended")

# COMMAND ----------

# Cell 4A - Wide transformation: tổng doanh thu theo sản phẩm
df_by_product = (
    df.groupBy("product_sk")
      .agg(
          F.sum("net_amount").alias("total_net"),
          F.count("*").alias("so_dong")
      )
)

df_by_product.explain()

# COMMAND ----------

# Cell 4B - Action: chạy thật và xem top 5 sản phẩm doanh thu cao nhất
df_by_product.orderBy(F.desc("total_net")).show(5, truncate=False)

# COMMAND ----------

# Cell 4C - Đếm khách hàng khác nhau: distinct là narrow hay wide?
df.select("customer_sk").distinct().explain()

# COMMAND ----------

# Cell 4D - Cùng phép groupBy, nhưng trên bảng lớn (~1.5 triệu dòng)
orders = spark.table("samples.tpch.orders")
print("Số dòng:", orders.count())

orders_by_cust = (
    orders.groupBy("o_custkey")
          .agg(F.sum("o_totalprice").alias("total_price"))
)

orders_by_cust.explain()

# COMMAND ----------

# Cell 5A - Đếm số dòng trong từng partition khi ĐỌC fact_sales
(
    df.select(F.spark_partition_id().alias("partition_id"))
      .groupBy("partition_id")
      .count()
      .orderBy("partition_id")
      .show()
)

# COMMAND ----------

# Cell 5B - Đếm số dòng trong từng partition khi ĐỌC orders (7,5 triệu dòng)
(
    orders.select(F.spark_partition_id().alias("partition_id"))
          .groupBy("partition_id")
          .count()
          .orderBy("partition_id")
          .show()
)

# COMMAND ----------

# Cell 5C - Số partition THỰC TẾ sau shuffle của orders_by_cust
so_partition = (
    orders_by_cust.select(F.spark_partition_id().alias("partition_id"))
                  .distinct()
                  .count()
)
print("Số partition sau shuffle (thực tế):", so_partition)

# COMMAND ----------

# Cell 5D - Action để xem Query Profile: top 5 khách có tổng giá trị đơn cao nhất
orders_by_cust.orderBy(F.desc("total_price")).show(5)

# COMMAND ----------

# Cell 5D - Action để xem Query Profile: top 5 khách có tổng giá trị đơn cao nhất
orders_by_cust.orderBy(F.desc("total_price")).show(5)