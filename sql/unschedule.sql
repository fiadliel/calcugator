-- Use the same database, role and quota_schema as schedule.sql.
\set ON_ERROR_STOP on
SELECT cron.unschedule('calcugator-sweep-' || md5(:'quota_schema'));
