-- Target table for snowplow_zerobus with the default column list.
-- Replace <catalog>.<schema> and <service-principal-application-id>.
CREATE TABLE IF NOT EXISTS <catalog>.<schema>.snowplow_events (
  event_id STRING,
  app_id STRING,
  platform STRING,
  event STRING,
  event_vendor STRING,
  event_name STRING,
  event_version STRING,
  collector_tstamp TIMESTAMP,
  dvce_created_tstamp TIMESTAMP,
  derived_tstamp TIMESTAMP,
  etl_tstamp TIMESTAMP,
  user_id STRING,
  domain_userid STRING,
  network_userid STRING,
  domain_sessionid STRING,
  domain_sessionidx INT,
  page_url STRING,
  page_title STRING,
  page_referrer STRING,
  se_category STRING,
  se_action STRING,
  se_label STRING,
  se_property STRING,
  se_value DOUBLE,
  useragent STRING,
  v_tracker STRING,
  contexts VARIANT,
  unstruct_event VARIANT,
  rescue VARIANT
) USING DELTA;

-- Keep fields that don't match the table in `rescue` instead of refusing the record.
-- The tag goes on the column, not on the table.
ALTER TABLE <catalog>.<schema>.snowplow_events ALTER COLUMN rescue SET TAGS ('zerobus-rescue');

GRANT USE CATALOG ON CATALOG <catalog> TO `<service-principal-application-id>`;
GRANT USE SCHEMA ON SCHEMA <catalog>.<schema> TO `<service-principal-application-id>`;
GRANT SELECT, MODIFY ON TABLE <catalog>.<schema>.snowplow_events TO `<service-principal-application-id>`;
