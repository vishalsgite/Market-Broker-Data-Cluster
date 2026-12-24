-- V56 binds a token to an applied activation. The mutable canonical row is
-- not a historical specification. Read terms from that activation's V16 run.
CREATE VIEW kite_contract_vintage AS
SELECT a.activation, a.version_id, a.run_id, b.instrument_token, b.mapping_version,
       b.canonical_instrument_id, p.instrument_class, p.underlying, p.expiry_date,
       p.strike_price, p.option_type, p.exchange, p.segment, p.trading_symbol,
       p.lot_size, p.tick_size, x.instrument_type, r.started_at, r.completed_at,
       greatest(a.applied_at,m.effective_from) AS valid_from,
       least(a.retired_at,m.effective_to,
             (p.expiry_date+1)::timestamp AT TIME ZONE 'Asia/Kolkata') AS valid_to,
       greatest(a.applied_at,r.completed_at,p.recorded_at,m.effective_from) AS available_at
  FROM kite_master_activation a
  JOIN kite_activation_binding b USING (activation)
  JOIN provider_instrument_mappings m ON m.provider='KITE'
       AND m.provider_instrument_id=b.instrument_token::text AND m.mapping_version=b.mapping_version
       AND m.canonical_instrument_id=b.canonical_instrument_id
  JOIN instrument_master_snapshot_runs r ON r.run_id=a.run_id AND r.provider='KITE'
  JOIN provider_instrument_master_snapshots p ON p.run_id=a.run_id AND p.provider='KITE'
       AND p.snapshot_date=r.snapshot_date AND p.provider_instrument_id=m.provider_instrument_id
  JOIN exchange_instruments x ON x.version_id=a.version_id AND x.instrument_token=b.instrument_token
       AND x.exchange=p.exchange AND x.segment=p.segment AND x.trading_symbol=p.trading_symbol
       AND x.lot_size=p.lot_size AND x.tick_size=p.tick_size
 WHERE a.applied_at IS NOT NULL AND r.run_status='COMPLETED' AND r.completed_at IS NOT NULL
   AND r.total_parsed=a.entries AND r.total_persisted=a.entries
   AND m.validation_status='VALID' AND m.mapping_status<>'REVOKED'
   AND ((p.tick_size>0 AND p.lot_size>0)
        OR (p.instrument_class='INDEX' AND p.tick_size>=0 AND p.lot_size>=0));

-- No conversion of unversioned V10 assignments. Each approval identifies
-- a pair of archived masters, an explicit period and independent evidence.
CREATE TABLE dhan_chart_approval (
    activation bigint NOT NULL,
    instrument_token bigint NOT NULL,
    dhan_run uuid NOT NULL REFERENCES instrument_master_snapshot_runs(run_id),
    trading_date date NOT NULL,
    exchange_segment text NOT NULL CHECK (exchange_segment IN ('IDX_I','NSE_EQ','NSE_FNO')),
    security_id bigint NOT NULL CHECK (security_id BETWEEN 1 AND 4294967295),
    dhan_instrument text NOT NULL,
    valid_from timestamptz NOT NULL,
    valid_to timestamptz NOT NULL,
    evidence_ref text NOT NULL CHECK (length(trim(evidence_ref)) BETWEEN 1 AND 256),
    approved_at timestamptz NOT NULL,
    PRIMARY KEY (activation,instrument_token,trading_date),
    UNIQUE (activation,exchange_segment,security_id,trading_date),
    FOREIGN KEY (activation,instrument_token) REFERENCES kite_activation_binding(activation,instrument_token),
    CHECK (valid_from < valid_to AND valid_from >= (trading_date::timestamp AT TIME ZONE 'Asia/Kolkata')
           AND valid_to <= ((trading_date+1)::timestamp AT TIME ZONE 'Asia/Kolkata'))
);

-- Only the explicit issuer-approved pair is comparable. Derivative symbols
-- are provider-native. Validate economics and chart family independently.
CREATE FUNCTION verify_dhan_chart() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_OP <> 'INSERT' THEN
        RAISE EXCEPTION 'Chart evidence is immutable';
    END IF;
    NEW.approved_at := clock_timestamp();
    IF NOT EXISTS (
        SELECT FROM kite_contract_vintage k
        JOIN instrument_master_snapshot_runs r ON r.run_id=NEW.dhan_run AND r.provider='DHAN'
          AND r.run_status='COMPLETED' AND r.total_parsed=r.total_persisted AND r.total_parsed>0
          AND r.completed_at <= NEW.approved_at AND r.snapshot_date=NEW.trading_date
          AND r.total_persisted=(SELECT count(*) FROM provider_instrument_master_snapshots WHERE run_id=r.run_id)
        JOIN provider_instrument_master_snapshots d ON d.run_id=r.run_id AND d.provider='DHAN'
          AND d.snapshot_date=NEW.trading_date AND d.exchange='NSE' AND d.segment=NEW.exchange_segment
          AND d.provider_instrument_id=(NEW.security_id + (CASE d.segment WHEN 'IDX_I' THEN 0
                 WHEN 'NSE_EQ' THEN 1 ELSE 2 END::bigint << 32))::text
        WHERE k.activation=NEW.activation AND k.instrument_token=NEW.instrument_token
          AND k.valid_from<=NEW.valid_from AND (k.valid_to IS NULL OR k.valid_to>=NEW.valid_to)
          AND k.available_at<=NEW.approved_at
          AND k.instrument_class=d.instrument_class AND k.tick_size=d.tick_size AND k.lot_size=d.lot_size
          AND k.expiry_date IS NOT DISTINCT FROM d.expiry_date
          AND k.strike_price IS NOT DISTINCT FROM d.strike_price
          AND k.option_type IS NOT DISTINCT FROM d.option_type
          AND ((k.exchange='NFO' AND d.segment='NSE_FNO' AND k.underlying=d.underlying
                AND ((k.segment='NFO-OPT' AND k.instrument_class='OPTION' AND NEW.dhan_instrument='OPTIDX')
                  OR (k.segment='NFO-FUT' AND k.instrument_class='FUTURE' AND NEW.dhan_instrument='FUTIDX')))
            OR (k.exchange='NSE' AND k.segment='NSE' AND d.segment='NSE_EQ' AND k.instrument_class='EQUITY'
                AND NEW.dhan_instrument='EQUITY' AND k.trading_symbol=d.trading_symbol)
            OR (k.exchange='NSE' AND k.segment='INDICES' AND d.segment='IDX_I' AND k.instrument_class='INDEX'
                AND NEW.dhan_instrument='INDEX' AND k.trading_symbol=d.trading_symbol))
    ) THEN
        RAISE EXCEPTION 'Missing or incompatible historical chart evidence';
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER qualify_dhan_chart BEFORE INSERT OR UPDATE OR DELETE ON dhan_chart_approval
    FOR EACH ROW EXECUTE FUNCTION verify_dhan_chart();

-- A completed run is a sealed evidence set. The existing snapshot writer
-- holds this same run lock during batch append and finalization.
CREATE FUNCTION seal_master_run() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF TG_TABLE_NAME='instrument_master_snapshot_runs' THEN
        IF OLD.run_status='COMPLETED' THEN RAISE EXCEPTION 'Master run is sealed'; END IF;
    ELSIF TG_OP='INSERT' THEN
        PERFORM 1 FROM instrument_master_snapshot_runs WHERE run_id=NEW.run_id AND run_status='IN_PROGRESS' FOR SHARE;
        IF NOT FOUND THEN RAISE EXCEPTION 'Master run is not open'; END IF;
    ELSE
        RAISE EXCEPTION 'Master entries are immutable';
    END IF;
    IF TG_OP='DELETE' THEN RETURN OLD; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER seal_snapshot_run BEFORE UPDATE OR DELETE ON instrument_master_snapshot_runs
    FOR EACH ROW EXECUTE FUNCTION seal_master_run();
CREATE TRIGGER seal_snapshot_entries BEFORE INSERT OR UPDATE OR DELETE ON provider_instrument_master_snapshots
    FOR EACH ROW EXECUTE FUNCTION seal_master_run();

-- One explicit approval per key and trading date in an activation. A retry
-- returns the original approval clock only for an identical instruction.
CREATE FUNCTION approve_dhan_chart(p_activation bigint, p_token bigint, p_run uuid,
    p_segment text, p_security bigint, p_family text, p_from timestamptz,
    p_to timestamptz, p_reference text) RETURNS timestamptz LANGUAGE plpgsql AS $$
DECLARE result timestamptz;
BEGIN
    INSERT INTO dhan_chart_approval(activation,instrument_token,dhan_run,trading_date,
        exchange_segment,security_id,dhan_instrument,valid_from,valid_to,evidence_ref)
    VALUES(p_activation,p_token,p_run,(p_from AT TIME ZONE 'Asia/Kolkata')::date,
           p_segment,p_security,p_family,p_from,p_to,p_reference)
    ON CONFLICT (activation,instrument_token,trading_date) DO NOTHING;
    SELECT approved_at INTO STRICT result FROM dhan_chart_approval
    WHERE activation=p_activation AND instrument_token=p_token AND dhan_run=p_run
      AND exchange_segment=p_segment AND security_id=p_security AND dhan_instrument=p_family
      AND valid_from=p_from AND valid_to=p_to AND evidence_ref=p_reference;
    RETURN result;
END $$;
