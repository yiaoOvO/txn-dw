-- ============================================================
-- DWD 交易明细宽表：ODS -> DWD
-- 2026-12-22
-- 清洗 + 去重 + 维度关联（merchant / user）
-- ============================================================

SET hive.exec.dynamic.partition.mode=nonstrict;
SET spark.sql.sources.partitionOverwriteMode=dynamic;
SET spark.sql.shuffle.partitions=8;

CREATE OR REPLACE TEMPORARY VIEW dwd_dedup AS
WITH ranked AS (
  SELECT
    txn_id,
    user_id,
    merchant_id,
    amount,
    to_timestamp(txn_time)                             AS txn_time,
    hour(to_timestamp(txn_time))                       AS txn_hour,
    status,
    channel,
    CAST(CASE WHEN status = '成功' THEN 1 ELSE 0 END AS TINYINT) AS is_success,
    CAST(CASE WHEN status = '退款' THEN 1 ELSE 0 END AS TINYINT) AS is_refund,
    date_format(to_timestamp(txn_time), 'yyyy-MM-dd')  AS dt,
    row_number() OVER (
      PARTITION BY txn_id
      ORDER BY to_timestamp(txn_time) DESC
    ) AS rn
  FROM txn_dw.ods_txn
  WHERE amount > 0
    AND status IN ('成功', '失败', '退款')
    AND channel IN ('APP', '小程序', 'PC')
    AND to_timestamp(txn_time) IS NOT NULL
)
SELECT
  txn_id, user_id, merchant_id, amount, txn_time, txn_hour,
  status, channel, is_success, is_refund, dt
FROM ranked
WHERE rn = 1;

INSERT OVERWRITE TABLE txn_dw.dwd_txn_detail PARTITION (dt)
SELECT
  d.txn_id,
  d.user_id,
  d.merchant_id,
  d.amount,
  d.txn_time,
  d.txn_hour,
  d.status,
  d.channel,
  d.is_success,
  d.is_refund,
  m.merchant_name,
  m.category AS merchant_category,
  m.city     AS merchant_city,
  u.user_level,
  d.dt
FROM dwd_dedup d
LEFT JOIN txn_dw.dim_merchant m ON d.merchant_id = m.merchant_id
LEFT JOIN txn_dw.dim_user     u ON d.user_id     = u.user_id;
