-- =====================================================================
-- weather_dw 物理模型（MySQL 8.0）
-- 说明：DWD 按 obs_time_bj 年度 RANGE 分区；DWS/ADS 为预聚合表。
-- =====================================================================

CREATE TABLE IF NOT EXISTS dim_station (
  station_id    CHAR(11)     NOT NULL,
  usaf          CHAR(6)      NOT NULL,
  wban          CHAR(5)      NOT NULL,
  station_name  VARCHAR(100) NOT NULL,
  province      VARCHAR(50)  NOT NULL,
  adcode        VARCHAR(10)  DEFAULT NULL,
  country       CHAR(2)      DEFAULT NULL,
  lat           DECIMAL(9,6) NOT NULL,
  lon           DECIMAL(9,6) NOT NULL,
  elev_m        DECIMAL(7,1) DEFAULT NULL,
  begin_date    DATE         DEFAULT NULL,
  end_date      DATE         DEFAULT NULL,
  ghcn_id       VARCHAR(11)  DEFAULT NULL,
  PRIMARY KEY (station_id),
  KEY idx_province (province),
  KEY idx_lat_lon (lat, lon)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='站点维表';

CREATE TABLE IF NOT EXISTS dwd_obs_hourly (
  station_id       CHAR(11)     NOT NULL,
  obs_time_bj      DATETIME     NOT NULL COMMENT '北京时间 UTC+8',
  obs_time_utc     DATETIME     NOT NULL COMMENT 'UTC',
  year             SMALLINT     DEFAULT NULL,
  report_type      VARCHAR(8)   DEFAULT NULL,
  temp_c           FLOAT        DEFAULT NULL COMMENT '气温 ℃',
  dew_c            FLOAT        DEFAULT NULL COMMENT '露点 ℃',
  slp_hpa          FLOAT        DEFAULT NULL COMMENT '海平面气压 hPa',
  wind_dir_deg     SMALLINT     DEFAULT NULL COMMENT '风向 度',
  wind_speed_ms    FLOAT        DEFAULT NULL COMMENT '风速 m/s',
  precip_period_mm FLOAT        DEFAULT NULL COMMENT 'AA1 时段累计降水 mm',
  precip_period_h  TINYINT      DEFAULT NULL COMMENT 'AA1 时段长度 h',
  vis_km           FLOAT        DEFAULT NULL COMMENT '能见度 km',
  rh_pct           FLOAT        DEFAULT NULL COMMENT '相对湿度 %（Magnus 派生）',
  wind_force       TINYINT      DEFAULT NULL COMMENT '蒲福风级',
  season_code      TINYINT      DEFAULT NULL COMMENT '1春2夏3秋4冬',
  qc_flag          TINYINT      NOT NULL DEFAULT 0 COMMENT '0通过 1可疑 2异常置空',
  qc_rule_hits     VARCHAR(100) NOT NULL DEFAULT '',
  is_imputed       TINYINT      NOT NULL DEFAULT 0,
  imputed_fields   VARCHAR(100) NOT NULL DEFAULT '',
  PRIMARY KEY (station_id, obs_time_bj),
  KEY idx_obs_bj (obs_time_bj),
  KEY idx_year (year)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='标准化逐时地面观测明细（ODS->DWD）'
PARTITION BY RANGE COLUMNS (obs_time_bj) (
  PARTITION p2015 VALUES LESS THAN ('2016-01-01 00:00:00'),
  PARTITION p2016 VALUES LESS THAN ('2017-01-01 00:00:00'),
  PARTITION p2017 VALUES LESS THAN ('2018-01-01 00:00:00'),
  PARTITION p2018 VALUES LESS THAN ('2019-01-01 00:00:00'),
  PARTITION p2019 VALUES LESS THAN ('2020-01-01 00:00:00'),
  PARTITION p2020 VALUES LESS THAN ('2021-01-01 00:00:00'),
  PARTITION p2021 VALUES LESS THAN ('2022-01-01 00:00:00'),
  PARTITION p2022 VALUES LESS THAN ('2023-01-01 00:00:00'),
  PARTITION p2023 VALUES LESS THAN ('2024-01-01 00:00:00'),
  PARTITION p2024 VALUES LESS THAN ('2025-01-01 00:00:00'),
  PARTITION p2025 VALUES LESS THAN ('2026-01-01 00:00:00'),
  PARTITION pmax  VALUES LESS THAN (MAXVALUE)
);

CREATE TABLE IF NOT EXISTS dws_daily_station (
  station_id       CHAR(11) NOT NULL,
  date             DATE     NOT NULL,
  temp_avg_c       FLOAT, temp_max_c FLOAT, temp_min_c FLOAT, temp_range_c FLOAT,
  dew_avg_c        FLOAT, slp_avg_hpa FLOAT,
  wind_speed_avg_ms FLOAT, wind_speed_max_ms FLOAT, wind_force_max TINYINT,
  rh_avg_pct       FLOAT, vis_avg_km FLOAT,
  obs_count        SMALLINT, temp_valid_count SMALLINT,
  prcp_ghcn_mm     FLOAT COMMENT 'GHCN-Daily 日降水 mm（降水主口径）',
  tmax_ghcn_c      FLOAT, tmin_ghcn_c FLOAT, tavg_ghcn_c FLOAT, awnd_ghcn_ms FLOAT,
  PRIMARY KEY (station_id, date),
  KEY idx_date (date)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='站点日汇总';

CREATE TABLE IF NOT EXISTS dws_monthly_station (
  station_id       CHAR(11) NOT NULL,
  `year_month`     CHAR(7)  NOT NULL,
  temp_avg_c       FLOAT, temp_max_c FLOAT, temp_min_c FLOAT, temp_std_c FLOAT,
  precip_total_mm  FLOAT, precip_days SMALLINT,
  wind_speed_avg_ms FLOAT, wind_speed_max_ms FLOAT,
  rh_avg_pct       FLOAT, slp_avg_hpa FLOAT, vis_avg_km FLOAT,
  obs_count        INT, valid_days SMALLINT,
  PRIMARY KEY (station_id, `year_month`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='站点月汇总';

CREATE TABLE IF NOT EXISTS dws_annual_station (
  station_id       CHAR(11) NOT NULL,
  year             SMALLINT NOT NULL,
  temp_avg_c       FLOAT, temp_max_c FLOAT, temp_min_c FLOAT, temp_std_c FLOAT,
  precip_total_mm  FLOAT, precip_days SMALLINT,
  wind_speed_avg_ms FLOAT, rh_avg_pct FLOAT, slp_avg_hpa FLOAT,
  obs_count        INT,
  PRIMARY KEY (station_id, year)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='站点年汇总';

CREATE TABLE IF NOT EXISTS ads_map_station_point (
  station_id    CHAR(11) NOT NULL,
  station_name  VARCHAR(100), province VARCHAR(50), lat DECIMAL(9,6), lon DECIMAL(9,6), elev_m DECIMAL(7,1),
  temp_avg_c    FLOAT, precip_total_mm FLOAT, wind_avg_ms FLOAT, rh_avg_pct FLOAT,
  latest_obs_time DATETIME, complete_pct FLOAT,
  PRIMARY KEY (station_id), KEY idx_province (province)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 地图点位';

CREATE TABLE IF NOT EXISTS ads_heatmap_station_month (
  station_id  CHAR(11) NOT NULL,
  month       TINYINT  NOT NULL,
  temp_clim_c FLOAT, precip_clim_mm FLOAT, rh_clim_pct FLOAT,
  PRIMARY KEY (station_id, month)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 站点×月份气候态热力矩阵';

CREATE TABLE IF NOT EXISTS ads_stats_summary (
  station_id CHAR(11) NOT NULL,
  element    VARCHAR(20) NOT NULL,
  mean_v DOUBLE, max_v DOUBLE, min_v DOUBLE, std_v DOUBLE, cv DOUBLE,
  p05 DOUBLE, p50 DOUBLE, p95 DOUBLE,
  trend_per_decade DOUBLE, n BIGINT,
  PRIMARY KEY (station_id, element)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 站点要素统计摘要';

CREATE TABLE IF NOT EXISTS ads_correlation (
  station_id CHAR(11) NOT NULL,
  element_x  VARCHAR(20) NOT NULL,
  element_y  VARCHAR(20) NOT NULL,
  pearson_r  DOUBLE, spearman_r DOUBLE, n BIGINT,
  PRIMARY KEY (station_id, element_x, element_y)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 多要素相关';

CREATE TABLE IF NOT EXISTS ads_extremes (
  id         BIGINT AUTO_INCREMENT PRIMARY KEY,
  station_id CHAR(11) NOT NULL,
  element    VARCHAR(20) NOT NULL,
  extreme_type VARCHAR(4) NOT NULL,
  value_v    DOUBLE NOT NULL,
  obs_time_bj DATETIME NOT NULL,
  KEY idx_elem_type_val (element, extreme_type, value_v),
  KEY idx_station (station_id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 站点要素极值';

CREATE TABLE IF NOT EXISTS ads_trend_series (
  station_id CHAR(11) NOT NULL,
  element    VARCHAR(20) NOT NULL,
  granularity VARCHAR(8) NOT NULL,
  ts         DATETIME NOT NULL,
  value_v    DOUBLE,
  PRIMARY KEY (station_id, element, granularity, ts)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS 折线序列（日/月/年）';

CREATE TABLE IF NOT EXISTS ads_trend_sampled (
  station_id CHAR(11) NOT NULL,
  element    VARCHAR(20) NOT NULL,
  granularity VARCHAR(8) NOT NULL,
  seq        SMALLINT NOT NULL,
  ts         DATETIME NOT NULL,
  value_v    DOUBLE,
  PRIMARY KEY (station_id, element, granularity, seq)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COMMENT='ADS LTTB 抽样序列';