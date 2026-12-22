-- One private schema per run. All times are Unix milliseconds.
CREATE TABLE clock_rows (
    slot integer PRIMARY KEY,
    observed bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

-- Call after locking all conflicting resources. The wall override is only
-- for deterministic rollback tests. The benchmark always uses server time.
CREATE FUNCTION observe_ms(target integer, wall bigint DEFAULT NULL)
RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    committed bigint;
    sampled bigint;
BEGIN
    SELECT max(observed) INTO committed FROM clock_rows;
    IF committed IS NULL THEN RAISE EXCEPTION 'missing clock rows'; END IF;
    sampled := coalesce(wall, floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint);
    IF sampled <= committed THEN RETURN committed; END IF;
    -- The WHERE clause is rechecked if another writer wins the row lock.
    UPDATE clock_rows SET observed = sampled
    WHERE slot = target AND observed < sampled;
    IF NOT FOUND AND NOT EXISTS (SELECT FROM clock_rows WHERE slot = target) THEN
        RAISE EXCEPTION 'missing clock slot %', target;
    END IF;
    RETURN sampled;
END
$$;

-- Model one reservation issued at zero, with a one-tick TTL and two-tick
-- first-use interval. The advisory lock also covers an absent receipt.
CREATE TABLE receipt (id integer PRIMARY KEY, deadline bigint NOT NULL);

CREATE FUNCTION replay_probe(action text, target integer, wall bigint)
RETURNS text LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    t bigint;
    expires bigint;
BEGIN
    -- Deliberate negative control for the stale snapshot race.
    IF action = 'early' THEN t := observe_ms(target, wall); END IF;
    PERFORM pg_advisory_xact_lock(hashtext(current_schema()), 1);
    IF t IS NULL THEN t := observe_ms(target, wall); END IF;
    IF action = 'collect' THEN
        IF t < 2 THEN RAISE EXCEPTION 'early cleanup'; END IF;
        DELETE FROM receipt WHERE id = 1;
        RETURN 'collected';
    END IF;
    IF t >= 2 THEN RETURN 'outside_window'; END IF;
    SELECT deadline INTO expires FROM receipt WHERE id = 1;
    IF FOUND THEN
        IF t >= expires THEN RETURN 'expired'; END IF;
        RETURN 'replay';
    END IF;
    INSERT INTO receipt VALUES (1,t+1);
    RETURN 'admitted';
END
$$;

-- One update per request isolates the effect of the clock on disjoint
-- and shared payers. This is not a reservation or settlement implementation.
CREATE TABLE counter (
    payer integer PRIMARY KEY,
    units bigint NOT NULL DEFAULT 0,
    last_ms bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 70);

CREATE FUNCTION clock_probe(client integer, slots integer, workload integer)
RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    account integer := CASE WHEN workload = 1 THEN client ELSE 0 END;
    t bigint;
BEGIN
    IF workload <> 0 THEN
        PERFORM FROM counter WHERE payer = account FOR NO KEY UPDATE;
        IF NOT FOUND THEN RAISE EXCEPTION 'missing payer'; END IF;
    END IF;
    IF slots = 0 THEN
        -- Wall time alone is a performance control without replay safety.
        t := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    ELSE
        t := observe_ms(client % slots);
    END IF;
    IF workload <> 0 THEN
        UPDATE counter SET units = units+1, last_ms = t
        WHERE payer = account AND (slots = 0 OR t >= last_ms);
        IF NOT FOUND THEN RAISE EXCEPTION 'payer clock regressed'; END IF;
    END IF;
    RETURN t;
END
$$;
