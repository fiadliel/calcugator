-- Benchmark only. Sample after both sets of locks. The incoming floor
-- rounds down to 100 ms. Add 99 ms to bound earlier observations.
CREATE FUNCTION sample_time(keys_ text[], OUT t bigint, OUT upper_ms bigint)
LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    previous bigint;
    checkpoint_ms bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Calcugator requires Read Committed';
    END IF;
    SELECT max(observed) INTO STRICT previous FROM quota_clock HAVING count(*) = 4;
    t := greatest(previous, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint);
    IF keys_ IS NOT NULL THEN
        SELECT greatest(t, max(observed)) INTO t FROM quota_balance WHERE payer = ANY(keys_);
    END IF;
    upper_ms := greatest(t, previous + 99);
    checkpoint_ms := t - t % 100;
    IF checkpoint_ms > previous THEN
        UPDATE quota_clock SET observed = checkpoint_ms
            WHERE slot = pg_backend_pid() % 4 AND observed < checkpoint_ms;
    END IF;
END $$;

CREATE FUNCTION quota_now() RETURNS bigint LANGUAGE sql VOLATILE AS $$
    SELECT t FROM sample_time(NULL)
$$;
