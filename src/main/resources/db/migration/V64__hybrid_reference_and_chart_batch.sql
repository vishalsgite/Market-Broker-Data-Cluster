-- Reference decisions are pull snapshots. No candle/outbox writer consumes them.
CREATE TABLE hybrid_reference_policy (
    version text PRIMARY KEY,
    policy jsonb NOT NULL
);
CREATE TABLE hybrid_reference_decision (
    decision_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
    provider_token bigint NOT NULL,
    canonical uuid NOT NULL,
    trading_date date NOT NULL,
    gateway bigint NOT NULL,
    activation bigint NOT NULL,
    policy_version text NOT NULL REFERENCES hybrid_reference_policy(version),
    decided_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    evidence jsonb NOT NULL,
    transition jsonb NOT NULL
);
CREATE FUNCTION seal_hybrid_decision() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Reference decisions and policy versions are immutable';
END $$;
CREATE TRIGGER hybrid_policy_versions BEFORE UPDATE OR DELETE ON hybrid_reference_policy
    FOR EACH ROW EXECUTE FUNCTION seal_hybrid_decision();
CREATE TRIGGER hybrid_decision_history BEFORE UPDATE OR DELETE ON hybrid_reference_decision
    FOR EACH ROW EXECUTE FUNCTION seal_hybrid_decision();
CREATE INDEX hybrid_reference_history ON hybrid_reference_decision(canonical,trading_date,decision_id DESC);
CREATE INDEX dhan_stream_history ON dhan_acquisition(master,canonical,source_id,admission DESC)
    WHERE canonical IS NOT NULL;

-- Prepare candidates from sealed source files. Ambiguities are visible. Only the
-- issuer can supply the actual interval and independent approval reference.
CREATE FUNCTION prepare_dhan_charts(p_run uuid) RETURNS TABLE (
    activation bigint, instrument_token bigint, dhan_run uuid, exchange_segment text,
    security_id bigint, dhan_instrument text, valid_from timestamptz, valid_to timestamptz,
    candidates bigint, evidence_ref text
) LANGUAGE sql STABLE AS $$
    SELECT k.activation,k.instrument_token,r.run_id,d.segment,
        d.provider_instrument_id::bigint & 4294967295,
        CASE k.instrument_class WHEN 'EQUITY' THEN 'EQUITY' WHEN 'INDEX' THEN 'INDEX'
            WHEN 'OPTION' THEN 'OPTIDX' WHEN 'FUTURE' THEN 'FUTIDX' END,
        greatest(k.valid_from,b.lo),least(k.valid_to,b.hi),
        count(d.provider_instrument_id) OVER (PARTITION BY k.activation,k.instrument_token),
        NULL::text
    FROM instrument_master_snapshot_runs r
    CROSS JOIN LATERAL (SELECT r.snapshot_date::timestamp AT TIME ZONE 'Asia/Kolkata' lo,
         (r.snapshot_date+1)::timestamp AT TIME ZONE 'Asia/Kolkata' hi) b
    JOIN kite_contract_vintage k ON k.valid_from < b.hi AND coalesce(k.valid_to,'infinity') > b.lo
    LEFT JOIN provider_instrument_master_snapshots d ON d.run_id=r.run_id AND d.provider='DHAN'
        AND d.exchange='NSE' AND d.instrument_class=k.instrument_class
        AND (k.expiry_date,k.strike_price,k.option_type,k.lot_size,k.tick_size) IS NOT DISTINCT FROM
            (d.expiry_date,d.strike_price,d.option_type,d.lot_size,d.tick_size)
        AND ((k.exchange='NFO' AND d.segment='NSE_FNO' AND d.underlying=k.underlying)
            OR (k.exchange='NSE' AND d.segment IN ('IDX_I','NSE_EQ') AND d.trading_symbol=k.trading_symbol))
    WHERE r.run_id=p_run AND r.provider='DHAN' AND r.run_status='COMPLETED'
        AND r.total_parsed=r.total_persisted AND r.total_parsed>0
        AND k.exchange IN ('NSE','NFO')
$$;

-- The outer exception block rolls back all writes on a dry run or ANY
-- rejected row, including conflicts between two rows in the same batch.
CREATE FUNCTION import_dhan_charts(instructions jsonb, apply_changes boolean DEFAULT false)
RETURNS jsonb LANGUAGE plpgsql AS $$
DECLARE
    row_data jsonb;
    entry dhan_chart_approval%ROWTYPE;
    n bigint := 0;
    inserted bigint := 0;
    retries bigint := 0;
    problems jsonb := '[]';
    stamp timestamptz;
    existing boolean;
    reason text;
BEGIN
    IF jsonb_typeof(instructions) IS DISTINCT FROM 'array' OR jsonb_array_length(instructions)=0 THEN
        RAISE EXCEPTION 'Expected nonempty approval instructions';
    END IF;
    BEGIN
        -- Serialize operator writes (including single approvals) so that reported
        -- insert/duplicate counts remain exact. Readers retain ordinary access.
        LOCK TABLE dhan_chart_approval IN SHARE ROW EXCLUSIVE MODE;
        FOR row_data IN SELECT value FROM jsonb_array_elements(instructions) LOOP
            n := n + 1;
            BEGIN
                IF NOT (row_data ?& ARRAY['activation','instrument_token','dhan_run','exchange_segment',
                              'security_id','dhan_instrument','valid_from','valid_to','evidence_ref'])
                        OR coalesce(length(trim(row_data->>'evidence_ref')),0)=0 THEN
                    RAISE EXCEPTION USING ERRCODE='P0701';
                END IF;
                IF NOT coalesce((row_data->>'valid_from') ~ 'T[0-9:]+([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$',false)
                    OR NOT coalesce((row_data->>'valid_to') ~ 'T[0-9:]+([.][0-9]{1,6})?(Z|[+-][0-9]{2}:[0-9]{2})$',false) THEN
                    RAISE EXCEPTION USING ERRCODE='P0702';
                END IF;
                SELECT * INTO entry FROM jsonb_populate_record(NULL::dhan_chart_approval,row_data);
                IF NOT EXISTS (SELECT FROM instrument_master_snapshot_runs
                        WHERE run_id=entry.dhan_run AND provider='DHAN' AND run_status='COMPLETED')
                    OR NOT EXISTS (SELECT FROM kite_activation_binding WHERE activation=entry.activation
                        AND instrument_token=entry.instrument_token) THEN
                    RAISE EXCEPTION USING ERRCODE='P0701';
                END IF;
                existing := EXISTS (SELECT FROM dhan_chart_approval WHERE activation=entry.activation
                    AND instrument_token=entry.instrument_token AND trading_date=
                       (entry.valid_from AT TIME ZONE 'Asia/Kolkata')::date);
                stamp := approve_dhan_chart(entry.activation,entry.instrument_token,entry.dhan_run,
                    entry.exchange_segment,entry.security_id,entry.dhan_instrument,entry.valid_from,
                    entry.valid_to,entry.evidence_ref);
                IF existing THEN retries := retries+1; ELSE inserted := inserted+1; END IF;
            EXCEPTION
                WHEN SQLSTATE 'P0701' OR SQLSTATE 'P0702' OR no_data_found OR integrity_constraint_violation
                     OR raise_exception OR data_exception THEN
                    reason := CASE SQLSTATE WHEN 'P0701' THEN 'MISSING_EVIDENCE'
                        WHEN 'P0002' THEN 'CONFLICT' WHEN '23505' THEN 'CONFLICT'
                        WHEN 'P0001' THEN 'INCOMPATIBLE_OR_INCOMPLETE' ELSE 'INVALID' END;
                    problems := problems || jsonb_build_object('row',n,'reason',reason);
            END;
        END LOOP;
        IF apply_changes IS NOT TRUE OR problems <> '[]'::jsonb THEN
            RAISE EXCEPTION USING ERRCODE='P0703';
        END IF;
    EXCEPTION WHEN SQLSTATE 'P0703' THEN
        RETURN jsonb_build_object('applied',false,'rows',n,'candidates',inserted,'duplicates',retries,'errors',problems);
    END;
    RETURN jsonb_build_object('applied',true,'rows',n,'inserted',inserted,'duplicates',retries,'errors',problems);
END $$;
REVOKE EXECUTE ON FUNCTION import_dhan_charts(jsonb,boolean) FROM PUBLIC;
