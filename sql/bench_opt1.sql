SET spark.sql.shuffle.partitions=8;
SET hive.exec.dynamic.partition.mode=nonstrict;
SET spark.sql.sources.partitionOverwriteMode=dynamic;

DROP TABLE IF EXISTS txn_dw.bench_nopart;
CREATE TABLE txn_dw.bench_nopart
USING PARQUET
AS
SELECT d.dt, d.amount
FROM txn_dw.dwd_txn_detail d
CROSS JOIN (SELECT explode(sequence(1, 30)) AS k) k;

DROP TABLE IF EXISTS txn_dw.bench_part;
CREATE TABLE txn_dw.bench_part (
  amount DECIMAL(10,2)
)
USING PARQUET
PARTITIONED BY (dt STRING);

INSERT OVERWRITE TABLE txn_dw.bench_part PARTITION(dt)
SELECT d.amount, d.dt
FROM txn_dw.dwd_txn_detail d
CROSS JOIN (SELECT explode(sequence(1, 30)) AS k) k;
