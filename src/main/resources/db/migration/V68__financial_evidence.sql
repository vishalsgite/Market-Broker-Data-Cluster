-- The sync job stages exception rows only. A STATUS reviewer must attest a
-- complete annual segment manifest independently of the staged data.
CREATE FUNCTION calendar_exception_digest(y integer, s text) RETURNS text
    LANGUAGE plpgsql STABLE AS $$
BEGIN
    RETURN (SELECT encode(sha256(convert_to(jsonb_build_array(y,s,
        (SELECT jsonb_agg(jsonb_build_array(holiday_date,description,is_clearing_only)
                          ORDER BY holiday_date)
           FROM exchange_holidays WHERE holiday_date>=make_date(y,1,1) AND holiday_date<make_date(y+1,1,1)
             AND s=ANY(affected_segments)),
        (SELECT jsonb_agg(jsonb_build_array(session_date,pre_open_start,trading_start,trading_end,reason,session_type)
                          ORDER BY session_date)
           FROM special_trading_sessions WHERE session_date>=make_date(y,1,1) AND session_date<make_date(y+1,1,1)
             AND s=ANY(affected_segments)))::text,'UTF8')),'hex'));
END $$;

CREATE TABLE market_calendar_attestation (
    id uuid PRIMARY KEY, calendar_year integer NOT NULL, segment text NOT NULL,
    source text NOT NULL CHECK (btrim(source)<>''), version text NOT NULL CHECK (btrim(version)<>''),
    evidence text NOT NULL CHECK (btrim(evidence)<>''), actor name NOT NULL, known_at timestamptz NOT NULL,
    complete boolean NOT NULL CHECK (complete),
    expected_digest text NOT NULL CHECK(expected_digest ~ '^[a-f0-9]{64}$'),
    UNIQUE(calendar_year,segment,known_at), UNIQUE(calendar_year,segment,source,version),
    CHECK (segment IN ('NSE_FNO','NSE_EQUITY'))
);
CREATE FUNCTION check_calendar_attestation() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.actor := session_user;
    NEW.known_at := clock_timestamp();
    IF NOT EXISTS (SELECT FROM market_reviewer WHERE actor=session_user AND source=NEW.source AND purpose='STATUS')
       OR NOT EXISTS (SELECT FROM exchange_holidays WHERE extract(year FROM holiday_date)=NEW.calendar_year
                        AND NEW.segment=ANY(affected_segments) AND NOT is_clearing_only)
       OR NEW.expected_digest IS DISTINCT FROM calendar_exception_digest(NEW.calendar_year,NEW.segment)
    THEN RAISE EXCEPTION 'Unverified annual calendar'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER attest_calendar BEFORE INSERT ON market_calendar_attestation
    FOR EACH ROW EXECUTE FUNCTION check_calendar_attestation();
CREATE TRIGGER immutable_calendar BEFORE UPDATE OR DELETE ON market_calendar_attestation
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();

-- An independent observer can prove the value at the exact opening boundary.
-- Never treat the first trade, a prior close or a partial-day owner as a reset.
CREATE TABLE market_open_counter (
    id uuid PRIMARY KEY, provider text NOT NULL CHECK(provider='KITE'),
    canonical uuid NOT NULL REFERENCES canonical_instruments(canonical_instrument_id),
    token bigint NOT NULL, generation uuid NOT NULL, master uuid NOT NULL,
    session_open timestamptz NOT NULL, counter bigint NOT NULL CHECK(counter>=0),
    evidence text NOT NULL CHECK (btrim(evidence)<>''), actor name NOT NULL, known_at timestamptz NOT NULL,
    UNIQUE(provider,canonical,token,generation,master,session_open)
);
CREATE FUNCTION check_open_counter() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.actor := session_user;
    NEW.known_at := clock_timestamp();
    IF NEW.session_open>NEW.known_at OR NOT EXISTS (
        SELECT FROM market_reviewer WHERE actor=session_user AND source=NEW.provider AND purpose='HISTORY')
    THEN RAISE EXCEPTION 'Unverified opening counter'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER attest_open_counter BEFORE INSERT ON market_open_counter
    FOR EACH ROW EXECUTE FUNCTION check_open_counter();
CREATE TRIGGER immutable_open_counter BEFORE UPDATE OR DELETE ON market_open_counter
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();
