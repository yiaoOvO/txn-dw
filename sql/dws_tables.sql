-- ============================================================
-- DWS 层：三张每日汇总表
-- 2026-12-28 · W10
-- 来源：txn_dw.dwd_txn_detail
-- ============================================================

SET hive.exec.dynamic.partition.mode=nonstrict;
SET spark.sql.sources.partitionOverwriteMode=dynamic;
SET spark.sql.shuffle.partitions=8;

-- 1) 每日大盘（一行一天）
INSERT OVERWRITE TABLE txn_dw.dws_trade_daily PARTITION (dt)
SELECT
  COUNT(*)                                                              AS total_cnt,
  CAST(SUM(is_success) AS BIGINT)                                       AS success_cnt,
  CAST(SUM(is_refund)  AS BIGINT)                                       AS refund_cnt,
  CAST(SUM(CASE WHEN is_success = 1 THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS gmv,
  CASE WHEN COUNT(*) = 0 THEN 0 ELSE ROUND(SUM(is_success) / COUNT(*), 2) END AS pay_success_rate,
  CASE WHEN COUNT(*) = 0 THEN 0 ELSE ROUND(SUM(is_refund)  / COUNT(*), 2) END AS refund_rate,
  CASE WHEN SUM(is_success) = 0 THEN 0
       ELSE CAST(ROUND(SUM(CASE WHEN is_success = 1 THEN amount ELSE 0 END) / SUM(is_success), 2) AS DECIMAL(18,2))
  END                                                                   AS avg_order_value,
  dt
FROM txn_dw.dwd_txn_detail
GROUP BY dt;

-- 2) 每日渠道（一行 = 一天 + 一个渠道）
INSERT OVERWRITE TABLE txn_dw.dws_channel_daily PARTITION (dt)
SELECT
  channel,
  COUNT(*)                                                              AS total_cnt,
  CAST(SUM(is_success) AS BIGINT)                                       AS success_cnt,
  CAST(SUM(is_refund)  AS BIGINT)                                       AS refund_cnt,
  CAST(SUM(CASE WHEN is_success = 1 THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS gmv,
  CASE WHEN COUNT(*) = 0 THEN 0 ELSE ROUND(SUM(is_success) / COUNT(*), 2) END AS pay_success_rate,
  dt
FROM txn_dw.dwd_txn_detail
GROUP BY dt, channel;

-- 3) 每日商户（一行 = 一天 + 一个商户）
INSERT OVERWRITE TABLE txn_dw.dws_merchant_daily PARTITION (dt)
SELECT
  merchant_id,
  COUNT(*)                                                              AS total_cnt,
  CAST(SUM(is_success) AS BIGINT)                                       AS success_cnt,
  CAST(SUM(is_refund)  AS BIGINT)                                       AS refund_cnt,
  CAST(SUM(CASE WHEN is_success = 1 THEN amount ELSE 0 END) AS DECIMAL(18,2)) AS gmv,
  CASE WHEN COUNT(*) = 0 THEN 0 ELSE ROUND(SUM(is_refund) / COUNT(*), 2) END AS refund_rate,
  dt
FROM txn_dw.dwd_txn_detail
GROUP BY dt, merchant_id;
