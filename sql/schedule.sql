-- Optional pg_cron job. Run through psql with -v quota_schema=quotas.
-- Register in the quota database as the role that should execute the job.
\set ON_ERROR_STOP on
-- Resolve the exact schema and sweep function before registering anything.
SELECT format('%I.quota_sweep(integer)', :'quota_schema')::regprocedure;
SELECT cron.schedule(
    'calcugator-sweep-' || md5(:'quota_schema'),
    '1 second',
    format('DO %L', format($job$
BEGIN
    FOR i IN 1..64 LOOP
        SET LOCAL search_path = %I;
        EXIT WHEN quota_sweep(256) < 256;
        COMMIT;
    END LOOP;
END
$job$, :'quota_schema'))
) AS job_id;
