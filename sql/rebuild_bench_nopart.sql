SET spark.sql.shuffle.partitions=8;

DROP TABLE IF EXISTS txn_dw.bench_nopart;
CREATE TABLE txn_dw.bench_nopart
USING PARQUET
AS
SELECT /*+ REPARTITION(8) */ d.dt, d.amount
FROM txn_dw.dwd_txn_detail d
CROSS JOIN (SELECT explode(sequence(1, 30)) AS k) k;
