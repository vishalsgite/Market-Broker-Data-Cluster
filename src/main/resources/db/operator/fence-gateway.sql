-- Operator only, AFTER physical process, producer, sidecar and socket fencing.
-- Use a unique external audit receipt. Never call on a timer or on context shutdown.
WITH expected AS MATERIALIZED (
    SELECT high_water FROM gateway_generation
    WHERE singleton AND high_water = :generation FOR UPDATE
), closed AS (
    UPDATE gateway_execution AS e SET fenced_at = clock_timestamp(), fence_receipt = :receipt
    FROM expected
    WHERE e.generation = expected.high_water AND e.owner_id = :owner AND e.fenced_at IS NULL
      AND EXISTS (SELECT FROM live_gateway_ownership WHERE singleton
                  AND generation = e.generation AND owner_id = e.owner_id)
    RETURNING e.generation, e.owner_id
)
DELETE FROM live_gateway_ownership c USING closed
WHERE c.singleton AND c.owner_id = closed.owner_id AND c.generation = closed.generation
