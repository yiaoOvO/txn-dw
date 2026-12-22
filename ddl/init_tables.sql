-- ============================================================
-- 交易数仓 · 建库建表 DDL
-- 2026-12-19 · W8
-- 引擎：Spark SQL（Hive catalog / Parquet / dt 分区）
-- ============================================================

CREATE DATABASE IF NOT EXISTS txn_dw;

-- ============================================================
-- 一、ODS 层：原样贴源
-- ============================================================
CREATE TABLE IF NOT EXISTS txn_dw.ods_txn (
  txn_id       STRING,
  user_id      BIGINT,
  merchant_id  BIGINT,
  amount       DECIMAL(10,2),
  txn_time     STRING,
  status       STRING,
  channel      STRING
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'ODS 交易贴源表（原样，不做加工）';

-- ============================================================
-- 二、DWD 层：明细事实 + 维度
-- ============================================================
CREATE TABLE IF NOT EXISTS txn_dw.dwd_txn_detail (
  txn_id       STRING,
  user_id      BIGINT,
  merchant_id  BIGINT,
  amount       DECIMAL(10,2),
  txn_time     TIMESTAMP,
  txn_hour     INT,
  status       STRING,
  channel      STRING,
  is_success   TINYINT,
  is_refund    TINYINT,
  merchant_name STRING,
  merchant_category STRING,
  merchant_city STRING,
  user_level STRING
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'DWD 交易明细事实表（一行一笔交易）';

CREATE TABLE IF NOT EXISTS txn_dw.dim_user (
  user_id        BIGINT,
  register_date  DATE,
  user_level     STRING
)
USING PARQUET
COMMENT '用户维度表';

CREATE TABLE IF NOT EXISTS txn_dw.dim_merchant (
  merchant_id    BIGINT,
  merchant_name  STRING,
  category       STRING,
  city           STRING
)
USING PARQUET
COMMENT '商户维度表';

CREATE TABLE IF NOT EXISTS txn_dw.dim_date (
  dt          STRING,
  year        INT,
  quarter     INT,
  month       INT,
  day         INT,
  week        INT,
  weekday     INT,
  is_weekend  TINYINT
)
USING PARQUET
COMMENT '日期维度表（一行一天）';

-- ============================================================
-- 三、DWS 层：轻度汇总
-- ============================================================
CREATE TABLE IF NOT EXISTS txn_dw.dws_trade_daily (
  total_cnt        BIGINT,
  success_cnt      BIGINT,
  refund_cnt       BIGINT,
  gmv              DECIMAL(18,2),
  pay_success_rate DOUBLE,
  refund_rate      DOUBLE,
  avg_order_value  DECIMAL(18,2)
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'DWS 每日大盘汇总（一行一天）';

CREATE TABLE IF NOT EXISTS txn_dw.dws_channel_daily (
  channel          STRING,
  total_cnt        BIGINT,
  success_cnt      BIGINT,
  refund_cnt       BIGINT,
  gmv              DECIMAL(18,2),
  pay_success_rate DOUBLE
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'DWS 每日渠道汇总（一行 = 一天 + 一个渠道）';

CREATE TABLE IF NOT EXISTS txn_dw.dws_merchant_daily (
  merchant_id  BIGINT,
  total_cnt    BIGINT,
  success_cnt  BIGINT,
  refund_cnt   BIGINT,
  gmv          DECIMAL(18,2),
  refund_rate  DOUBLE
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'DWS 每日商户汇总（一行 = 一天 + 一个商户）';

-- ============================================================
-- 四、ADS 层：面向报表的结果表
-- ============================================================
CREATE TABLE IF NOT EXISTS txn_dw.ads_trade_overview_daily (
  gmv              DECIMAL(18,2),
  success_cnt      BIGINT,
  total_cnt        BIGINT,
  refund_cnt       BIGINT,
  pay_success_rate DOUBLE,
  refund_rate      DOUBLE,
  avg_order_value  DECIMAL(18,2)
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'ADS 每日成交大盘报表（老板看）';

CREATE TABLE IF NOT EXISTS txn_dw.ads_channel_share_daily (
  channel  STRING,
  gmv      DECIMAL(18,2),
  share    DOUBLE
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'ADS 每日渠道占比报表（运营看）';

CREATE TABLE IF NOT EXISTS txn_dw.ads_merchant_rank_daily (
  rank_no        INT,
  merchant_id    BIGINT,
  merchant_name  STRING,
  gmv            DECIMAL(18,2),
  order_cnt      BIGINT
)
USING PARQUET
PARTITIONED BY (dt STRING)
COMMENT 'ADS 每日商户 GMV 排行报表（运营看）';
