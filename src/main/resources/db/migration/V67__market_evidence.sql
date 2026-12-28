-- No initial grants. Only a separate reference administrator may provision
-- market_reviewer. Never grant application users ownership of the review schema.
CREATE TABLE market_reviewer (
    actor name NOT NULL, source text NOT NULL, purpose text NOT NULL,
    PRIMARY KEY (actor,source,purpose),
    CHECK (purpose IN ('STATUS','HISTORY','QUARANTINE'))
);
CREATE TABLE market_notice (
    id uuid PRIMARY KEY, stream text NOT NULL, payload jsonb NOT NULL,
    recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    sent_at timestamptz, kafka_partition int, kafka_offset bigint
);
CREATE INDEX pending_market_notice ON market_notice(recorded_at,id) WHERE sent_at IS NULL;

-- A terminal execution is not itself a proof of uninterrupted receipt.
CREATE FUNCTION record_gateway_gap() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    IF OLD.fenced_at IS NULL AND NEW.fenced_at IS NOT NULL THEN
        INSERT INTO market_notice(id,stream,payload)
        VALUES (NEW.fence_receipt,'gateway/'||NEW.generation,jsonb_build_object(
          'schemaVersion',1,'kind','COVERAGE_UNCONFIRMED','id',NEW.fence_receipt,
          'owner',NEW.owner_id,'generation',NEW.generation,'from',NEW.acquired_at,
          'until',NEW.fenced_at,'lastObservedAt',NEW.last_observed_at,
          'scope','GATEWAY','continuity','UNPROVEN','missingCount',NULL));
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER witness_gateway_end AFTER UPDATE OF fenced_at ON gateway_execution
    FOR EACH ROW EXECUTE FUNCTION record_gateway_gap();

-- One status stream per independent incident. Resume closes only its own halt.
CREATE TABLE market_status (
    event_id uuid PRIMARY KEY, incident uuid NOT NULL, predecessor uuid UNIQUE REFERENCES market_status(event_id),
    source text NOT NULL, evidence text NOT NULL CHECK (length(btrim(evidence))>0),
    actor name NOT NULL, segment text NOT NULL CHECK(segment IN ('NSE_FNO','NSE_EQUITY')),
    canonical uuid REFERENCES canonical_instruments(canonical_instrument_id),
    action text NOT NULL CHECK(action IN ('HALT','RESUME','CORRECT','WITHDRAW','UNKNOWN','NO_TRADE')),
    event_at timestamptz NOT NULL, received_at timestamptz NOT NULL, known_at timestamptz NOT NULL,
    starts_at timestamptz NOT NULL, ends_at timestamptz,
    CHECK(event_at<=received_at AND received_at<=known_at AND starts_at<=event_at),
    CHECK(ends_at IS NULL OR ends_at>starts_at AND ends_at<=event_at)
);
CREATE UNIQUE INDEX first_market_status ON market_status(incident) WHERE predecessor IS NULL;
CREATE INDEX market_status_cut ON market_status(segment,canonical,known_at);

CREATE FUNCTION validate_market_status() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p market_status%ROWTYPE;
BEGIN
    NEW.actor := session_user;
    IF NOT EXISTS (SELECT FROM market_reviewer WHERE actor=session_user AND source=NEW.source AND purpose='STATUS')
        THEN RAISE EXCEPTION 'No status authority'; END IF;
    NEW.known_at := clock_timestamp();
    IF NEW.predecessor IS NULL THEN
        IF NEW.action NOT IN ('HALT','UNKNOWN','NO_TRADE') THEN RAISE EXCEPTION 'Missing status predecessor'; END IF;
    ELSE
        SELECT * INTO STRICT p FROM market_status WHERE event_id=NEW.predecessor;
        IF (p.incident,p.source,p.segment,p.canonical) IS DISTINCT FROM
           (NEW.incident,NEW.source,NEW.segment,NEW.canonical) OR p.known_at>=NEW.known_at
           OR NEW.action NOT IN ('CORRECT','WITHDRAW','RESUME') OR p.action='WITHDRAW'
           OR NEW.action='RESUME' AND (p.ends_at IS NOT NULL OR p.action NOT IN ('HALT','CORRECT')
               OR NEW.starts_at<>p.starts_at OR NEW.ends_at IS DISTINCT FROM NEW.event_at)
           OR NEW.action='WITHDRAW' AND (p.starts_at,p.ends_at) IS DISTINCT FROM (NEW.starts_at,NEW.ends_at)
           THEN RAISE EXCEPTION 'Invalid status chain'; END IF;
    END IF;
    IF NEW.action='HALT' AND NEW.ends_at IS NOT NULL OR NEW.action='NO_TRADE' AND
       (NEW.ends_at IS NULL OR NEW.canonical IS NULL) THEN RAISE EXCEPTION 'Invalid status interval'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_status BEFORE INSERT ON market_status FOR EACH ROW EXECUTE FUNCTION validate_market_status();
CREATE FUNCTION emit_market_status() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO market_notice(id,stream,payload) VALUES(NEW.event_id,'status/'||NEW.incident,
       jsonb_build_object('schemaVersion',1,'kind','SESSION_STATUS','id',NEW.event_id,
                          'continuity','UNPROVEN','status',to_jsonb(NEW)));
    RETURN NEW;
END $$;
CREATE TRIGGER publish_status AFTER INSERT ON market_status FOR EACH ROW EXECUTE FUNCTION emit_market_status();
CREATE TRIGGER immutable_status BEFORE UPDATE OR DELETE ON market_status
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();

-- Approval is a separate authenticated SQL session, never an HTTP request body.
CREATE TABLE market_proposal (
    id uuid PRIMARY KEY, purpose text NOT NULL CHECK(purpose IN ('HISTORY','QUARANTINE')),
    root uuid NOT NULL, predecessor uuid NOT NULL, amendment text NOT NULL CHECK(length(btrim(amendment))>0),
    source text NOT NULL, original_hash text NOT NULL, replacement_hash text NOT NULL,
    source_time timestamptz NOT NULL, received_at timestamptz NOT NULL,
    detected_at timestamptz NOT NULL, submitter name NOT NULL,
    proposal jsonb NOT NULL, UNIQUE(purpose,source,amendment),
    CHECK(source_time<=received_at AND received_at<=detected_at)
);
CREATE TABLE market_verdict (
    id uuid PRIMARY KEY REFERENCES market_proposal(id),
    action text NOT NULL CHECK(action IN ('APPROVE','REJECT','WITHDRAW')),
    original_hash text NOT NULL, replacement_hash text NOT NULL,
    actor name NOT NULL, evidence text NOT NULL CHECK(length(btrim(evidence))>0),
    reason text NOT NULL CHECK(length(btrim(reason))>0), decided_at timestamptz NOT NULL
);
CREATE FUNCTION review_evidence() RETURNS trigger LANGUAGE plpgsql AS $$
DECLARE p market_proposal%ROWTYPE;
BEGIN
    IF TG_TABLE_NAME='market_proposal' THEN
        NEW.submitter:=session_user;
        NEW.detected_at:=clock_timestamp();
    ELSE
        SELECT * INTO STRICT p FROM market_proposal WHERE id=NEW.id;
        NEW.actor:=session_user;
        NEW.decided_at:=clock_timestamp();
        IF NEW.actor=p.submitter OR p.detected_at>NEW.decided_at OR
           (NEW.original_hash,NEW.replacement_hash) IS DISTINCT FROM (p.original_hash,p.replacement_hash)
           OR NOT EXISTS (SELECT FROM market_reviewer WHERE actor=session_user AND source=p.source AND purpose=p.purpose)
            THEN RAISE EXCEPTION 'Independent scoped approval required'; END IF;
    END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER identify_submitter BEFORE INSERT ON market_proposal FOR EACH ROW EXECUTE FUNCTION review_evidence();
CREATE TRIGGER identify_reviewer BEFORE INSERT ON market_verdict FOR EACH ROW EXECUTE FUNCTION review_evidence();
CREATE TABLE market_revision (
    id uuid PRIMARY KEY REFERENCES market_verdict(id), root uuid NOT NULL,
    predecessor uuid NOT NULL UNIQUE, revision int NOT NULL CHECK(revision>0),
    available_at timestamptz NOT NULL, payload jsonb NOT NULL, UNIQUE(root,revision)
);
CREATE TABLE quarantine_original (
    id uuid PRIMARY KEY, delivery text NOT NULL, owner_id uuid NOT NULL REFERENCES gateway_execution(owner_id),
    captured_at timestamptz NOT NULL DEFAULT clock_timestamp(), payload text NOT NULL
);
CREATE INDEX quarantine_delivery ON quarantine_original(delivery);
DO $$
DECLARE t text;
BEGIN
    FOREACH t IN ARRAY ARRAY['market_proposal','market_verdict','market_revision','quarantine_original'] LOOP
        EXECUTE format('CREATE TRIGGER immutable BEFORE UPDATE OR DELETE ON %I FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite()',t);
    END LOOP;
END $$;

-- A single financial effect can never be assigned to two quarantine UUIDs.
CREATE TABLE reviewed_delivery (
    delivery text PRIMARY KEY, root uuid UNIQUE NOT NULL REFERENCES quarantine_original(id),
    canonical uuid NOT NULL, bucket timestamptz NOT NULL, UNIQUE(canonical,bucket)
);
CREATE TRIGGER immutable_reviewed_delivery BEFORE UPDATE OR DELETE ON reviewed_delivery
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();

-- Explicit, versioned corrections and exceptions to an exchange timetable.
CREATE TABLE market_day_revision (
    id uuid PRIMARY KEY, prior uuid UNIQUE REFERENCES market_day_revision(id),
    day date NOT NULL, canonical uuid NOT NULL REFERENCES canonical_instruments(canonical_instrument_id),
    source text NOT NULL, actor name NOT NULL, known_at timestamptz NOT NULL,
    evidence text NOT NULL CHECK(length(btrim(evidence))>0),
    state text NOT NULL CHECK(state IN ('CLOSED','SCHEDULED','UNRESOLVED')),
    opens time, closes time, auction_end time, confirmation_end time,
    CHECK ((auction_end IS NULL AND confirmation_end IS NULL) OR
           (state='SCHEDULED' AND auction_end IS NOT NULL AND confirmation_end IS NOT NULL AND
            closes<auction_end AND auction_end<=confirmation_end)),
    CHECK(CASE WHEN state='SCHEDULED' THEN opens IS NOT NULL AND closes IS NOT NULL AND opens<closes
               ELSE opens IS NULL AND closes IS NULL END)
);
CREATE UNIQUE INDEX first_market_day ON market_day_revision(canonical,day) WHERE prior IS NULL;
CREATE FUNCTION validate_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.actor := session_user;
    NEW.known_at := clock_timestamp();
    IF NOT EXISTS (SELECT FROM market_reviewer WHERE actor=session_user AND source=NEW.source AND purpose='STATUS')
      OR NEW.prior IS NOT NULL AND NOT EXISTS(SELECT FROM market_day_revision WHERE id=NEW.prior
         AND canonical=NEW.canonical AND day=NEW.day AND known_at<NEW.known_at)
        THEN RAISE EXCEPTION 'Invalid schedule authority'; END IF;
    RETURN NEW;
END $$;
CREATE TRIGGER check_day BEFORE INSERT ON market_day_revision FOR EACH ROW EXECUTE FUNCTION validate_day();
CREATE TRIGGER immutable_day BEFORE UPDATE OR DELETE ON market_day_revision
    FOR EACH ROW EXECUTE FUNCTION prevent_candle_coverage_rewrite();
CREATE FUNCTION emit_day() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO market_notice(id,stream,payload) VALUES(NEW.id,'day/'||NEW.canonical||'/'||NEW.day,
       jsonb_build_object('schemaVersion',1,'kind','CALENDAR_REVISION','id',NEW.id,
                          'continuity','UNPROVEN','schedule',to_jsonb(NEW)));
    RETURN NEW;
END $$;
CREATE TRIGGER publish_day AFTER INSERT ON market_day_revision FOR EACH ROW EXECUTE FUNCTION emit_day();
