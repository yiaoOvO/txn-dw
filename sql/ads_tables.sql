-- ============================================================
-- ADS 层：三张报表结果表
-- 2026-12-29 · W10
-- 来源：dws_trade_daily / dws_channel_daily / dws_merchant_daily
-- ============================================================

SET hive.exec.dynamic.partition.mode=nonstrict;
SET spark.sql.sources.partitionOverwriteMode=dynamic;
SET spark.sql.shuffle.partitions=8;

-- 1) 每日成交大盘报表（老板看）
INSERT OVERWRITE TABLE txn_dw.ads_trade_overview_daily PARTITION (dt)
SELECT
  gmv,
  success_cnt,
  total_cnt,
  refund_cnt,
  pay_success_rate,
  refund_rate,
  avg_order_value,
  dt
FROM txn_dw.dws_trade_daily;

-- 2) 每日渠道占比报表（运营看）
-- share = 该渠道 GMV / 当天总 GMV（窗口函数按天求和）
INSERT OVERWRITE TABLE txn_dw.ads_channel_share_daily PARTITION (dt)
SELECT
  channel,
  gmv,
  CASE WHEN SUM(gmv) OVER (PARTITION BY dt) = 0 THEN 0
       ELSE ROUND(gmv / SUM(gmv) OVER (PARTITION BY dt), 4)
  END AS share,
  dt
FROM txn_dw.dws_channel_daily;

-- 3) 每日商户 GMV 排行报表（运营看）
-- 全量排名：看 Top N 时外层再加 WHERE rank_no <= N
-- order_cnt = 成交笔数（success_cnt）
INSERT OVERWRITE TABLE txn_dw.ads_merchant_rank_daily PARTITION (dt)
SELECT
  ROW_NUMBER() OVER (PARTITION BY d.dt ORDER BY d.gmv DESC, d.merchant_id ASC) AS rank_no,
  d.merchant_id,
  m.merchant_name,
  d.gmv,
  d.success_cnt AS order_cnt,
  d.dt
FROM txn_dw.dws_merchant_daily d
LEFT JOIN txn_dw.dim_merchant m
  ON d.merchant_id = m.merchant_id;
