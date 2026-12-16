BEGIN;

-- Ticket 11741. The unscoped claim_projection() selected an outbox row from ANY deployment.
-- One store that serves several deployments therefore let a projector claim, and then publish,
-- another deployment's revision, and a busy deployment could starve an idle one.
--
-- The claim now takes an explicit deployment scope and filters the outbox on it. The scope is
-- a single deployment id, not an allowlist: the deployment id is the tenant boundary, the Redis
-- projection keys are per deployment, and one projector process serves one deployment.
--
-- CREATE OR REPLACE with a changed parameter list does NOT replace the old function, it adds an
-- overload and leaves the unscoped 3-argument version callable. DROP it explicitly first.
DROP FUNCTION IF EXISTS alloyium_runtime_config.claim_projection(text, timestamptz, timestamptz);

CREATE OR REPLACE FUNCTION alloyium_runtime_config.claim_projection(
  selected_deployment_id text,
  selected_worker_id text,
  selected_lease_expires_at timestamptz,
  selected_now timestamptz
)
RETURNS TABLE (
  deployment_id text,
  revision bigint,
  expected_parent_revision bigint,
  attempt_count integer,
  snapshot jsonb
)
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
BEGIN
  IF selected_deployment_id IS NULL
    OR selected_deployment_id !~ '^[a-z0-9][a-z0-9._-]{0,127}$' THEN
    RAISE EXCEPTION 'runtime_config_projection_deployment_scope_invalid';
  END IF;
  IF selected_worker_id !~ '^[A-Za-z0-9][A-Za-z0-9._:-]{0,191}$' THEN
    RAISE EXCEPTION 'runtime_config_projector_id_invalid';
  END IF;
  IF selected_lease_expires_at <= clock_timestamp() THEN
    RAISE EXCEPTION 'runtime_config_projection_lease_invalid';
  END IF;
  RETURN QUERY
  WITH selected AS (
    SELECT o.deployment_id, o.revision
    FROM alloyium_runtime_config.projection_outbox o
    JOIN alloyium_runtime_config.deployment d ON d.deployment_id = o.deployment_id
    WHERE o.deployment_id = selected_deployment_id
      AND d.committed_revision = o.revision
      AND (d.active_revision IS NOT DISTINCT FROM o.expected_parent_revision OR d.active_revision = o.revision)
      AND ((o.state IN ('pending', 'failed') AND o.next_attempt_at <= clock_timestamp())
        OR (o.state = 'projecting' AND o.claim_expires_at <= clock_timestamp()))
    ORDER BY o.next_attempt_at, o.deployment_id, o.revision
    FOR UPDATE OF o SKIP LOCKED LIMIT 1
  ), updated AS (
    UPDATE alloyium_runtime_config.projection_outbox o
    SET state = 'projecting', attempt_count = o.attempt_count + 1,
      claimed_by = selected_worker_id, claimed_at = clock_timestamp(), claim_expires_at = selected_lease_expires_at
    FROM selected
    WHERE o.deployment_id = selected.deployment_id AND o.revision = selected.revision
    RETURNING o.deployment_id, o.revision, o.expected_parent_revision, o.attempt_count
  )
  SELECT updated.deployment_id, updated.revision, updated.expected_parent_revision,
    updated.attempt_count, r.snapshot
  FROM updated
  JOIN alloyium_runtime_config.revision r
    ON r.deployment_id = updated.deployment_id AND r.revision = updated.revision;
END $$;

REVOKE ALL ON FUNCTION alloyium_runtime_config.claim_projection(text,text,timestamptz,timestamptz) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.claim_projection(text,text,timestamptz,timestamptz) TO alloyium_runtime_config_projector;

INSERT INTO alloyium_runtime_config.schema_migration (migration_id)
VALUES ('2026092301_claim_projection_deployment_scope')
ON CONFLICT (migration_id) DO NOTHING;

COMMIT;
