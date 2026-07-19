-- ClickHouse TimeSeries table used by the CH vs VM PromQL bench.
-- Requires a ClickHouse build with the experimental TimeSeries engine and
-- prometheusQuery support.
--
-- Also enable Prometheus remote_write on the server (see
-- config/clickhouse-prometheus.xml), then restart ClickHouse.
--
-- Apply with:
--   clickhouse-client --multiquery < sql/setup_clickhouse.sql

SET allow_experimental_time_series_table = 1;

CREATE TABLE IF NOT EXISTS default.prometheus
ENGINE = TimeSeries;
