-- Upgrade only with predecessors externally fenced. A V45 claim stays occupied.
CREATE TABLE gateway_generation (
    singleton boolean PRIMARY KEY CHECK (singleton),
    high_water bigint NOT NULL CHECK (high_water >= 0)
);
INSERT INTO gateway_generation VALUES (true, 0);

CREATE TABLE gateway_execution (
    generation bigint PRIMARY KEY CHECK (generation >= 0),
    owner_id uuid NOT NULL UNIQUE,
    acquired_at timestamptz NOT NULL DEFAULT clock_timestamp(),
    last_observed_at timestamptz,
    local_pending integer CHECK (local_pending >= 0),
    unconfirmed integer CHECK (unconfirmed >= 0),
    quarantined integer CHECK (quarantined >= 0),
    local_gap boolean,
    fenced_at timestamptz,
    fence_receipt uuid UNIQUE,
    disposition_receipt uuid UNIQUE,
    CHECK ((fenced_at IS NULL) = (fence_receipt IS NULL)),
    CHECK (disposition_receipt IS NULL OR fenced_at IS NOT NULL),
    UNIQUE (generation, owner_id)
);
CREATE UNIQUE INDEX gateway_single_open ON gateway_execution ((true)) WHERE fenced_at IS NULL;
CREATE INDEX gateway_unresolved ON gateway_execution (generation) WHERE disposition_receipt IS NULL;

-- Generation zero is reserved for an unresolved V45 incumbent.
ALTER TABLE live_gateway_ownership ADD COLUMN generation bigint;
INSERT INTO gateway_execution (generation, owner_id, acquired_at)
    SELECT 0, owner_id, claimed_at FROM live_gateway_ownership;
UPDATE live_gateway_ownership SET generation = 0;
ALTER TABLE live_gateway_ownership ALTER COLUMN generation SET NOT NULL;
ALTER TABLE live_gateway_ownership ADD CONSTRAINT gateway_registration
    FOREIGN KEY (generation, owner_id) REFERENCES gateway_execution (generation, owner_id);
