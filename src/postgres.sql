-- Install once in a dedicated, trusted schema. One schema per namespace.
DO $$
BEGIN
    IF current_setting('server_version_num')::integer < 190000 THEN
        RAISE EXCEPTION 'Calcugator requires PostgreSQL 19 or newer';
    END IF;
END $$;

CREATE TABLE quota_clock (
    slot integer PRIMARY KEY CHECK (slot BETWEEN 0 AND 3),
    observed bigint NOT NULL DEFAULT 0
) WITH (fillfactor = 70);
INSERT INTO quota_clock(slot) SELECT generate_series(0,3);

CREATE TABLE quota_balance (
    payer text COLLATE "C" PRIMARY KEY,
    capacity bigint NOT NULL CHECK (capacity BETWEEN 0 AND 4294967295),
    concurrent boolean NOT NULL,
    spent bigint NOT NULL CHECK (spent >= 0),
    held bigint NOT NULL CHECK (held >= 0),
    CHECK (spent + held <= 8589934590),
    CHECK (NOT concurrent OR spent = 0)
);

CREATE TABLE quota_receipt (
    id text COLLATE "C" PRIMARY KEY,
    admitted bigint NOT NULL,
    ttl bigint NOT NULL,
    deadline bigint NOT NULL,
    cutoff bigint NOT NULL,
    names text[] NOT NULL,
    capacities bigint[] NOT NULL,
    slots boolean[] NOT NULL,
    debits bigint[] NOT NULL,
    phase text NOT NULL CHECK (phase IN ('open','expired','settle','actual','consume')),
    report bigint[],
    due bigint GENERATED ALWAYS AS
        (CASE WHEN phase = 'open' THEN deadline ELSE cutoff END) STORED
);
CREATE INDEX quota_due ON quota_receipt(due);

-- Sample after taking all logical locks. A later SQL command in a VOLATILE
-- function gets a fresh Read Committed snapshot even after a lock wait.
CREATE FUNCTION quota_now() RETURNS bigint LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    previous bigint;
    wall bigint;
BEGIN
    IF current_setting('transaction_isolation') <> 'read committed' THEN
        RAISE EXCEPTION 'Calcugator requires Read Committed';
    END IF;
    SELECT max(observed) INTO STRICT previous FROM quota_clock HAVING count(*) = 4;
    wall := floor(extract(epoch FROM clock_timestamp()) * 1000)::bigint;
    IF wall <= previous THEN RETURN previous; END IF;
    UPDATE quota_clock SET observed = wall
        WHERE slot = pg_backend_pid() % 4 AND observed < wall;
    RETURN wall;
END $$;

-- Distinct advisory lock spaces for receipt IDs (two int keys) and
-- payers (one bigint). Hash collisions serialize unrelated calls only.
CREATE FUNCTION quota_lock(names text[]) RETURNS void LANGUAGE plpgsql AS $$
DECLARE
    k bigint;
BEGIN
    FOR k IN SELECT DISTINCT hashtextextended(name, hashtext(current_schema()))
             FROM unnest(names) AS p(name) ORDER BY 1
    LOOP
        PERFORM pg_advisory_xact_lock(k);
    END LOOP;
END $$;

-- Caller owns the receipt and every payer lock. A NULL report means expiry.
CREATE FUNCTION quota_release(r quota_receipt, amounts bigint[])
RETURNS void LANGUAGE plpgsql AS $$
BEGIN
    UPDATE quota_balance b SET
        held = b.held - r.debits[i],
        spent = b.spent + CASE WHEN b.concurrent THEN 0
                              ELSE coalesce(amounts[i], r.debits[i]) END
    FROM generate_subscripts(r.names,1) AS s(i)
    WHERE b.payer = r.names[i] AND r.debits[i] > 0;
    DELETE FROM quota_balance
        WHERE payer = ANY(r.names) AND spent = 0 AND held = 0;
END $$;

CREATE FUNCTION quota_apply(
    op text, issued bigint, nonce text, lifetime bigint, keys_ text[],
    caps bigint[], concurrent_ boolean[], maxima bigint[], usage_ bigint[], target bigint
) RETURNS TABLE(code text, value bigint) LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    rid text := issued::text || ':' || nonce;
    r quota_receipt;
    t bigint;
    until_ms bigint;
    idx integer;
BEGIN
    IF op NOT IN ('reserve','renew','settle','actual','consume') OR issued < 0
       OR (op = 'consume' AND (lifetime <> 0 OR true = ANY(concurrent_)))
       OR (op <> 'consume' AND lifetime NOT BETWEEN 1 AND 4294967295)
       OR (op = 'renew' AND target NOT BETWEEN 1 AND 4294967295)
       OR cardinality(keys_) = 0 OR cardinality(keys_) <> cardinality(caps)
       OR cardinality(keys_) <> cardinality(concurrent_)
       OR cardinality(keys_) <> cardinality(maxima)
       OR cardinality(keys_) <> (SELECT count(DISTINCT k) FROM unnest(keys_) AS u(k))
       OR EXISTS (SELECT FROM unnest(caps,maxima,concurrent_) AS u(c,m,s)
                  WHERE c IS NULL OR m IS NULL OR s IS NULL
                     OR c NOT BETWEEN 0 AND 4294967295 OR m NOT BETWEEN 0 AND 4294967295)
    THEN RAISE EXCEPTION 'invalid quota request'; END IF;

    PERFORM pg_advisory_xact_lock(hashtext(current_schema()),hashtext(rid));
    SELECT * INTO r FROM quota_receipt WHERE id = rid FOR UPDATE;
    PERFORM quota_lock(keys_);
    t := quota_now();
    value := 0;
    IF r.id IS NOT NULL THEN
        IF t >= r.cutoff THEN code := 'stale';
        ELSIF (r.phase = 'consume') <> (op = 'consume') THEN code := 'conflict';
        ELSIF (r.ttl,r.names,r.capacities,r.slots,r.debits)
              IS DISTINCT FROM (lifetime,keys_,caps,concurrent_,maxima)
        THEN code := 'conflict';
        ELSIF r.phase = 'consume' THEN code := 'settled';
        ELSIF r.phase IN ('settle','actual') THEN
            code := CASE WHEN op IN ('settle','actual') AND
                (op <> r.phase OR usage_ IS DISTINCT FROM r.report)
                THEN 'conflict' ELSE 'settled' END;
        ELSIF t >= r.deadline THEN code := 'expired';
        ELSIF op IN ('reserve','renew') THEN
            IF op = 'renew' AND r.admitted + target > r.deadline THEN
                r.deadline := r.admitted + target;
                UPDATE quota_receipt SET deadline = r.deadline,
                    cutoff = greatest(cutoff,r.deadline) WHERE id = rid;
            END IF;
            code := 'open';
            value := r.deadline - t;
        ELSIF usage_ IS NULL OR cardinality(usage_) <> cardinality(maxima)
            OR EXISTS (SELECT FROM generate_subscripts(maxima,1) AS s(i)
                WHERE usage_[i] IS NULL OR usage_[i] NOT BETWEEN 0 AND 4294967295
                   OR (usage_[i] > maxima[i] AND
                       (op = 'settle' OR concurrent_[i] OR maxima[i] = 0)))
        THEN code := 'invalid';
        ELSIF EXISTS (SELECT FROM generate_subscripts(keys_,1) AS s(i)
            JOIN quota_balance b ON b.payer = keys_[i]
            WHERE NOT b.concurrent AND b.spent + b.held - maxima[i] + usage_[i] > 8589934590)
        THEN code := 'overflow';
        ELSE
            PERFORM quota_release(r,usage_);
            UPDATE quota_receipt SET phase = op, report = usage_ WHERE id = rid;
            code := 'settled';
        END IF;
        RETURN NEXT;
        RETURN;
    END IF;

    IF issued > t OR issued <= t - 60000 THEN code := 'stale';
    ELSIF op NOT IN ('reserve','consume') THEN code := 'unknown';
    ELSE
        -- Preserve the request's order within each recovery class.
        SELECT reason, i INTO code, idx FROM (
            SELECT i, CASE
                WHEN b.capacity <> caps[i] OR b.concurrent <> concurrent_[i] THEN 'policy'
                WHEN maxima[i] > caps[i] THEN 'capacity'
                WHEN maxima[i] = 0 THEN NULL
                WHEN b.spent + maxima[i] > caps[i] THEN 'depleted'
                WHEN b.spent + b.held + maxima[i] > caps[i] THEN 'held'
            END AS reason
            FROM generate_subscripts(keys_,1) AS s(i)
            LEFT JOIN quota_balance b ON b.payer = keys_[i]
        ) AS denials
        WHERE reason IS NOT NULL
        ORDER BY CASE reason WHEN 'policy' THEN 1 WHEN 'capacity' THEN 2
                            WHEN 'depleted' THEN 3 ELSE 4 END, i
        LIMIT 1;
        IF FOUND THEN value := idx;
        ELSE
            INSERT INTO quota_balance AS b (payer,capacity,concurrent,spent,held)
                SELECT keys_[i],caps[i],concurrent_[i],
                       CASE WHEN op = 'consume' THEN maxima[i] ELSE 0 END,
                       CASE WHEN op = 'reserve' THEN maxima[i] ELSE 0 END
                FROM generate_subscripts(keys_,1) AS s(i) WHERE maxima[i] > 0
                ON CONFLICT (payer) DO UPDATE SET
                    spent = b.spent + excluded.spent, held = b.held + excluded.held;
            until_ms := t + lifetime;
            INSERT INTO quota_receipt(id,admitted,ttl,deadline,cutoff,names,capacities,slots,debits,phase)
            VALUES (rid,t,lifetime,until_ms,greatest(issued+60000,until_ms),
                    keys_,caps,concurrent_,maxima,
                    CASE WHEN op = 'consume' THEN 'consume' ELSE 'open' END);
            code := CASE WHEN op = 'consume' THEN 'settled' ELSE 'open' END;
            value := lifetime;
        END IF;
    END IF;
    RETURN NEXT;
END $$;

CREATE FUNCTION quota_sweep(batch integer) RETURNS integer LANGUAGE plpgsql VOLATILE AS $$
DECLARE
    open_ids text[];
    closed_ids text[];
    r quota_receipt;
    t bigint;
    processed integer;
BEGIN
    -- Lock receipts before payers. Only open holds can change balances.
    SELECT greatest(max(observed),floor(extract(epoch FROM clock_timestamp())*1000)::bigint)
        INTO t FROM quota_clock;
    SELECT array_agg(id) FILTER (WHERE phase = 'open'),
           array_agg(id) FILTER (WHERE phase <> 'open')
        INTO open_ids, closed_ids FROM (
        SELECT id, phase FROM quota_receipt WHERE due <= t
        ORDER BY due,id LIMIT least(batch,256) FOR UPDATE SKIP LOCKED
    ) AS locked;
    IF open_ids IS NOT NULL THEN
        PERFORM quota_lock(ARRAY(SELECT unnest(names) FROM quota_receipt WHERE id = ANY(open_ids)));
    END IF;
    -- Recheck time after waiting. A closed receipt is only a replay guard.
    t := quota_now();
    DELETE FROM quota_receipt WHERE id = ANY(closed_ids) AND due <= t;
    GET DIAGNOSTICS processed = ROW_COUNT;
    IF open_ids IS NULL THEN RETURN processed; END IF;
    FOR r IN SELECT * FROM quota_receipt WHERE id = ANY(open_ids) AND due <= t LOOP
        PERFORM quota_release(r,NULL);
        IF t >= r.cutoff THEN
            DELETE FROM quota_receipt WHERE id = r.id;
        ELSE
            UPDATE quota_receipt SET phase = 'expired' WHERE id = r.id;
        END IF;
        processed := processed + 1;
    END LOOP;
    RETURN processed;
END $$;

CREATE FUNCTION quota_report(keys_ text[], caps bigint[], concurrent_ boolean[])
RETURNS TABLE(at_ms bigint,spent_units bigint[],held_units bigint[])
LANGUAGE plpgsql VOLATILE AS $$
BEGIN
    PERFORM quota_lock(keys_);
    at_ms := quota_now();
    SELECT array_agg(coalesce(b.spent,0) ORDER BY i),
           array_agg(coalesce(b.held,0) ORDER BY i)
    INTO spent_units, held_units
    FROM generate_subscripts(keys_,1) AS s(i)
    LEFT JOIN quota_balance b ON b.payer = keys_[i]
    WHERE b.payer IS NULL OR (b.capacity = caps[i] AND b.concurrent = concurrent_[i]);
    IF cardinality(spent_units) IS DISTINCT FROM cardinality(keys_) THEN
        RAISE EXCEPTION 'quota policy changed';
    END IF;
    RETURN NEXT;
END $$;
