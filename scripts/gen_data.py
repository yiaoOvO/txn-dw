# -*- coding: utf-8 -*-
"""
交易数仓 · 2026 年造数脚本

生成 4 张表：
  txn_dw.ods_txn        100 万条交易（按 dt 分区，跨 2026 全年）
  txn_dw.dim_user       10 万用户
  txn_dw.dim_merchant   1 万商户
  txn_dw.dim_date       365 天日期

关键要求：20% 的交易集中在商户 1、2、3
"""

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

spark = (
    SparkSession.builder
    .appName("gen_txn_data")
    .config("spark.sql.catalogImplementation", "hive")
    .config("spark.sql.warehouse.dir", "/opt/spark/warehouse")
    .config("spark.sql.shuffle.partitions", "8")
    .enableHiveSupport()
    .getOrCreate()
)

spark.conf.set("hive.exec.dynamic.partition.mode", "nonstrict")
spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

N = 1_000_000

# ============================================================
# 交易明细 100 万条 -> ods_txn
# ============================================================
tx = spark.range(0, N).withColumnRenamed("id", "seq")

# txn_id：T0000000001 这种格式
tx = tx.withColumn("txn_id", F.format_string("T%010d", F.col("seq")))

# user_id：1 ~ 100000
tx = tx.withColumn("user_id", (F.floor(F.rand(42) * 100000) + 1).cast("bigint"))

# merchant_id：20% 的行落在商户 1/2/3；其余 80% 均匀落在 1..10000
tx = tx.withColumn(
    "merchant_id",
    F.when(F.rand(7) < 0.2, F.floor(F.rand(8) * 3) + 1)
     .otherwise(F.floor(F.rand(9) * 10000) + 1)
     .cast("bigint"),
)

# amount：0.01 ~ 5000.00
tx = tx.withColumn("amount", F.round(F.rand(11) * 4999.99 + 0.01, 2).cast("decimal(10,2)"))

# txn_time：2026 全年随机（起始时间 + 0~365天 的随机秒数）
start_unix = F.unix_timestamp(F.lit("2026-01-01 00:00:00"))
tx = tx.withColumn(
    "txn_time",
    F.from_unixtime(start_unix + (F.rand(12) * (365 * 24 * 3600)).cast("long")),
)

# dt 分区 = txn_time 前 10 位
tx = tx.withColumn("dt", F.substring(F.col("txn_time"), 1, 10))

# status：85% 成功 / 10% 失败 / 5% 退款
tx = tx.withColumn("_rs", F.rand(13))
tx = tx.withColumn(
    "status",
    F.when(F.col("_rs") < 0.85, F.lit("成功"))
     .when(F.col("_rs") < 0.95, F.lit("失败"))
     .otherwise(F.lit("退款")),
)
tx = tx.drop("_rs")

# channel：APP 60% / 小程序 25% / PC 15%
tx = tx.withColumn("_rc", F.rand(15))
tx = tx.withColumn(
    "channel",
    F.when(F.col("_rc") < 0.60, F.lit("APP"))
     .when(F.col("_rc") < 0.85, F.lit("小程序"))
     .otherwise(F.lit("PC")),
)
tx = tx.drop("_rc")

ods_df = tx.select(
    "txn_id", "user_id", "merchant_id", "amount",
    "txn_time", "status", "channel", "dt",
)
ods_df.createOrReplaceTempView("tmp_ods_txn")
spark.sql("""
INSERT OVERWRITE TABLE txn_dw.ods_txn PARTITION (dt)
SELECT txn_id, user_id, merchant_id, amount, txn_time, status, channel, dt
FROM tmp_ods_txn
""")
print("ODS 写入完成")

# ============================================================
# dim_user：10 万用户
# ============================================================
u = spark.range(1, 100001).withColumnRenamed("id", "user_id")
u = u.withColumn(
    "register_date",
    F.to_date(F.from_unixtime(
        F.unix_timestamp(F.lit("2024-01-01")) + (F.rand(21) * 730 * 86400).cast("long")
    )),
)
u = u.withColumn("_rl", F.rand(22))
u = u.withColumn(
    "user_level",
    F.when(F.col("_rl") < 0.70, F.lit("普通"))
     .when(F.col("_rl") < 0.95, F.lit("银牌"))
     .otherwise(F.lit("金牌")),
)
u = u.drop("_rl")
u.createOrReplaceTempView("tmp_dim_user")
spark.sql("""
INSERT OVERWRITE TABLE txn_dw.dim_user
SELECT user_id, register_date, user_level FROM tmp_dim_user
""")
print("dim_user 写入完成")

# ============================================================
# dim_merchant：1 万商户
# ============================================================
m = spark.range(1, 10001).withColumnRenamed("id", "merchant_id")
m = m.withColumn("merchant_name", F.concat(F.lit("商户"), F.col("merchant_id")))
m = m.withColumn("_rcat", F.rand(31))
m = m.withColumn(
    "category",
    F.when(F.col("_rcat") < 0.20, F.lit("餐饮"))
     .when(F.col("_rcat") < 0.40, F.lit("服饰"))
     .when(F.col("_rcat") < 0.60, F.lit("数码"))
     .when(F.col("_rcat") < 0.80, F.lit("家居"))
     .otherwise(F.lit("美妆")),
)
m = m.drop("_rcat")
m = m.withColumn("_rcity", F.rand(41))
m = m.withColumn(
    "city",
    F.when(F.col("_rcity") < 0.20, F.lit("北京"))
     .when(F.col("_rcity") < 0.40, F.lit("上海"))
     .when(F.col("_rcity") < 0.60, F.lit("广州"))
     .when(F.col("_rcity") < 0.75, F.lit("深圳"))
     .when(F.col("_rcity") < 0.90, F.lit("杭州"))
     .otherwise(F.lit("其他")),
)
m = m.drop("_rcity")
m.createOrReplaceTempView("tmp_dim_merchant")
spark.sql("""
INSERT OVERWRITE TABLE txn_dw.dim_merchant
SELECT merchant_id, merchant_name, category, city FROM tmp_dim_merchant
""")
print("dim_merchant 写入完成")

# ============================================================
# dim_date：2026 全年，一行一天
# ============================================================
date_df = spark.sql("""
SELECT
  date_format(d, 'yyyy-MM-dd')                          AS dt,
  year(d)                                               AS year,
  quarter(d)                                            AS quarter,
  month(d)                                              AS month,
  day(d)                                                AS day,
  weekofyear(d)                                         AS week,
  ((dayofweek(d) + 5) % 7) + 1                          AS weekday,
  CAST(CASE WHEN dayofweek(d) IN (1, 7) THEN 1 ELSE 0 END AS TINYINT) AS is_weekend
FROM (
  SELECT explode(sequence(to_date('2026-01-01'),
                          to_date('2026-12-31'),
                          interval 1 day)) AS d
)
""")
date_df.createOrReplaceTempView("tmp_dim_date")
spark.sql("""
INSERT OVERWRITE TABLE txn_dw.dim_date
SELECT dt, year, quarter, month, day, week, weekday, is_weekend FROM tmp_dim_date
""")
print("dim_date 写入完成")

# ============================================================
# 自检
# ============================================================
print("行数检查：")
for t in ("ods_txn", "dim_user", "dim_merchant", "dim_date"):
    print(f"  txn_dw.{t}: {spark.table(f'txn_dw.{t}').count()}")

print("商户 Top5（看倾斜是否造出来）：")
spark.sql("""
SELECT merchant_id, COUNT(*) AS cnt
FROM txn_dw.ods_txn
GROUP BY merchant_id
ORDER BY cnt DESC
LIMIT 5
""").show()

spark.stop()
print("全部完成")
