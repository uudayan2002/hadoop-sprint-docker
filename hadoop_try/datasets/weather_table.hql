-- Create database for climate data analysis
create database if not exists climate_data_db;
use climate_data_db;

-- Master data table (comprehensive dataset with all metrics)
create external table if not exists master_data (
  country string,
  year int,
  temp_max double,
  temp_min double,
  temp_mean double,
  precipitation_sum double,
  windspeed_max double,
  windgusts_max double,
  sunshine_duration double,
  co2 double,
  co2_per_capita double,
  coal_co2 double,
  oil_co2 double,
  gas_co2 double,
  cement_co2 double,
  population bigint,
  country_code string,
  tree_cover_extent_2000_ha double,
  area_ha double,
  tree_cover_loss_ha double,
  gross_emissions_co2e_all_gases_mg double,
  pct_tree_cover_2000 double,
  pct_loss_vs_extent double,
  co2_per_capita_calc double,
  co2_growth_abs double,
  co2_growth_prct double,
  co2_change_pct double,
  deforestation_pct double,
  baseline_temp double,
  temp_anomaly double
)
row format delimited
fields terminated by ','
lines terminated by '\n'
stored as textfile location 'hdfs://namenode:8020/user/hive/warehouse/climate_data_db.db/master_data';

-- CO2 emissions data table (2001-2023)
create external table if not exists co2_emissions (
  country string,
  year int,
  co2 double,
  co2_per_capita double,
  coal_co2 double,
  oil_co2 double,
  gas_co2 double,
  cement_co2 double,
  population bigint
)
row format delimited
fields terminated by ','
lines terminated by '\n'
stored as textfile location 'hdfs://namenode:8020/user/hive/warehouse/climate_data_db.db/co2_emissions';

-- Tree cover data table (2001-2023)
create external table if not exists tree_cover (
  country string,
  country_code string,
  tree_cover_extent_2000_ha double,
  area_ha double,
  year double,
  tree_cover_loss_ha double,
  gross_emissions_co2e_all_gases_mg double,
  pct_tree_cover_2000 double,
  pct_loss_vs_extent double
)
row format delimited
fields terminated by ','
lines terminated by '\n'
stored as textfile location 'hdfs://namenode:8020/user/hive/warehouse/climate_data_db.db/tree_cover';

-- Weather data table (yearly aggregates 2001-2023)
create external table if not exists weather_yearly (
  country string,
  year int,
  temp_max double,
  temp_min double,
  temp_mean double,
  precipitation_sum double,
  windspeed_max double,
  windgusts_max double,
  sunshine_duration double
)
row format delimited
fields terminated by ','
lines terminated by '\n'
stored as textfile location 'hdfs://namenode:8020/user/hive/warehouse/climate_data_db.db/weather_yearly';

-- Example queries to verify data loading
-- Show sample records from each table
-- select * from master_data limit 5;
-- select * from co2_emissions limit 5;
-- select * from tree_cover limit 5;
-- select * from weather_yearly limit 5;

-- Example analytical queries
-- CO2 emissions trend by country
-- select country, year, co2, co2_per_capita 
-- from co2_emissions 
-- where country = 'Argentina' 
-- order by year;

-- Temperature anomalies over time
-- select country, year, temp_mean, temp_anomaly, baseline_temp
-- from master_data 
-- where country = 'Argentina' 
-- order by year;

-- Deforestation and emissions correlation
-- select country, year, tree_cover_loss_ha, gross_emissions_co2e_all_gases_mg, pct_loss_vs_extent
-- from tree_cover 
-- where country = 'Argentina' 
-- order by year;