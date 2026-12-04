CREATE DATABASE IF NOT EXISTS food_loss_gold;

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.dim_date (
  `year` INT,
  `decade` INT
)
STORED AS PARQUET
LOCATION '/food_loss/gold/dim_date';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.dim_country (
  `country_key` INT,
  `area_code` INT,
  `country_name` STRING,
  `in_survey` BOOLEAN,
  `in_balance` BOOLEAN,
  `is_aggregate` BOOLEAN
)
STORED AS PARQUET
LOCATION '/food_loss/gold/dim_country';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.dim_item (
  `item_key` INT,
  `item_name` STRING,
  `is_group_total` BOOLEAN
)
STORED AS PARQUET
LOCATION '/food_loss/gold/dim_item';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.fact_food_loss (
  `country_key` INT,
  `item_key` INT,
  `cpc_code` STRING,
  `commodity` STRING,
  `year` INT,
  `food_supply_stage` STRING,
  `record_count` BIGINT,
  `mean_loss` DOUBLE,
  `median_loss` DOUBLE,
  `min_loss` DOUBLE,
  `max_loss` DOUBLE,
  `methods` STRING
)
STORED AS PARQUET
LOCATION '/food_loss/gold/fact_food_loss';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.fact_food_balance (
  `country_key` INT,
  `item_key` INT,
  `element_code` INT,
  `element` STRING,
  `unit` STRING,
  `year` INT,
  `value` DOUBLE
)
STORED AS PARQUET
LOCATION '/food_loss/gold/fact_food_balance';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.rejects (
  `source` STRING,
  `reason_code` STRING,
  `raw_json` STRING,
  `run_ts` TIMESTAMP
)
STORED AS PARQUET
LOCATION '/food_loss/gold/rejects';

CREATE EXTERNAL TABLE IF NOT EXISTS food_loss_gold.loss_vs_balance (
  `country_key` INT,
  `item_key` INT,
  `year` INT,
  `survey_loss_pct` DOUBLE,
  `survey_records` BIGINT,
  `fbs_losses` DOUBLE,
  `fbs_production` DOUBLE,
  `fbs_loss_pct` DOUBLE
)
STORED AS PARQUET
LOCATION '/food_loss/gold/loss_vs_balance';
