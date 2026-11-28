-- Target tables for the Airbyte Sample Data (Faker) source, one per stream.
-- Zerobus Ingest doesn't create tables. Each stream writes to <catalog>.<schema>.<table_prefix><stream>.
-- Column types match what the destination sends: date-time values as STRING, objects as JSON text
-- (nested_values = json_string), and the two Airbyte metadata columns.

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.airbyte_users (
  id BIGINT, created_at STRING, updated_at STRING, name STRING, title STRING, age BIGINT,
  email STRING, telephone STRING, gender STRING, language STRING, academic_degree STRING,
  nationality STRING, occupation STRING, height STRING, blood_type STRING, weight BIGINT,
  address STRING,
  _airbyte_raw_id STRING, _airbyte_emitted_at BIGINT,
  rescue VARIANT
) USING DELTA;

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.airbyte_products (
  id BIGINT, make STRING, model STRING, year BIGINT, price DOUBLE, created_at STRING, updated_at STRING,
  _airbyte_raw_id STRING, _airbyte_emitted_at BIGINT,
  rescue VARIANT
) USING DELTA;

CREATE TABLE IF NOT EXISTS <catalog>.<schema>.airbyte_purchases (
  id BIGINT, user_id BIGINT, product_id BIGINT, created_at STRING, updated_at STRING,
  added_to_cart_at STRING, purchased_at STRING, returned_at STRING,
  _airbyte_raw_id STRING, _airbyte_emitted_at BIGINT,
  rescue VARIANT
) USING DELTA;

-- The rescue tag goes on the rescue column itself.
ALTER TABLE <catalog>.<schema>.airbyte_users ALTER COLUMN rescue SET TAGS ('zerobus-rescue');
ALTER TABLE <catalog>.<schema>.airbyte_products ALTER COLUMN rescue SET TAGS ('zerobus-rescue');
ALTER TABLE <catalog>.<schema>.airbyte_purchases ALTER COLUMN rescue SET TAGS ('zerobus-rescue');

-- The service principal also needs USE CATALOG on the catalog, USE SCHEMA on the schema,
-- and SELECT and MODIFY on each of these tables.
-- See Prerequisites in the README.
