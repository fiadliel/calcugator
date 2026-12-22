-- Minimal controls for known, pre-existing payers. Fixed cost and no expiry.
CREATE TABLE ladder_balance (
    payer bigint PRIMARY KEY,
    spent bigint NOT NULL DEFAULT 0,
    held bigint NOT NULL DEFAULT 0,
    capacity bigint NOT NULL DEFAULT 1000000000
);
CREATE TABLE ladder_receipt (
    id bigint PRIMARY KEY,
    first_payer bigint NOT NULL,
    settled boolean NOT NULL
);

CREATE FUNCTION ladder_charge(first_id bigint, operation_id bigint, reserve boolean)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    eligible integer;
BEGIN
    PERFORM payer FROM ladder_balance
        WHERE payer IN (first_id,first_id+1) AND spent+held+7 <= capacity
        ORDER BY payer FOR UPDATE;
    GET DIAGNOSTICS eligible = ROW_COUNT;
    IF eligible <> 2 THEN RETURN 0; END IF;
    IF operation_id IS NOT NULL THEN
        INSERT INTO ladder_receipt VALUES (operation_id,first_id,NOT reserve)
            ON CONFLICT DO NOTHING;
        IF NOT FOUND THEN RETURN 0; END IF;
    END IF;
    UPDATE ladder_balance SET spent=spent+CASE WHEN reserve THEN 0 ELSE 7 END,
                              held=held+CASE WHEN reserve THEN 7 ELSE 0 END
        WHERE payer IN (first_id,first_id+1);
    RETURN 1;
END $$;

CREATE FUNCTION ladder_finish(operation_id bigint)
RETURNS bigint LANGUAGE plpgsql AS $$
DECLARE
    first_id bigint;
BEGIN
    UPDATE ladder_receipt SET settled=true WHERE id=operation_id AND NOT settled
        RETURNING first_payer INTO first_id;
    IF NOT FOUND THEN RETURN 0; END IF;
    PERFORM payer FROM ladder_balance WHERE payer IN (first_id,first_id+1)
        ORDER BY payer FOR UPDATE;
    UPDATE ladder_balance SET spent=spent+7,held=held-7 WHERE payer IN (first_id,first_id+1);
    RETURN 1;
END $$;

-- Reject a partial debit and a duplicate before using these controls for timing.
INSERT INTO ladder_balance(payer,capacity) VALUES(0,100),(1,6);
DO $$
BEGIN
    IF ladder_charge(0,1,false) <> 0 THEN RAISE EXCEPTION 'partial'; END IF;
    UPDATE ladder_balance SET capacity=100;
    IF ladder_charge(0,1,false) <> 1 OR ladder_charge(0,1,false) <> 0 THEN
        RAISE EXCEPTION 'duplicate';
    END IF;
    IF EXISTS (SELECT FROM ladder_balance WHERE spent<>7 OR held<>0) THEN
        RAISE EXCEPTION 'control balance';
    END IF;
END $$;
