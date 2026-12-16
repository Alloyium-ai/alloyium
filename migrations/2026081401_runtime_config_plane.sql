BEGIN;

-- Platform administrators provision these cluster-wide roles once. Tenant owners
-- validate them without CREATEROLE before any schema objects are created.
DO $$
DECLARE
  role_name text;
  role_row record;
BEGIN
  FOREACH role_name IN ARRAY ARRAY[
    'alloyium_runtime_config_reader',
    'alloyium_runtime_config_author',
    'alloyium_runtime_config_projector'
  ] LOOP
    SELECT * INTO role_row FROM pg_catalog.pg_roles WHERE rolname = role_name;
    IF NOT FOUND THEN
      RAISE EXCEPTION USING ERRCODE = '42704',
        MESSAGE = 'runtime_config_role_missing:' || role_name || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model',
        HINT = 'Platform admin SQL: docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolcanlogin THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':LOGIN' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolsuper THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':SUPERUSER' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolcreaterole THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':CREATEROLE' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolcreatedb THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':CREATEDB' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolreplication THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':REPLICATION' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF role_row.rolbypassrls THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_unsafe:' || role_name || ':BYPASSRLS' || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF EXISTS (SELECT 1 FROM pg_catalog.pg_auth_members WHERE member = role_row.oid) THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_membership:' || role_name || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF EXISTS (
      SELECT 1 FROM pg_catalog.pg_auth_members m
      JOIN pg_catalog.pg_roles member_role ON member_role.oid = m.member
      WHERE m.roleid = role_row.oid AND m.admin_option AND NOT member_role.rolsuper
    ) THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_admin_grant:' || role_name || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
    IF EXISTS (
      SELECT 1 FROM pg_catalog.pg_shdepend
      WHERE refclassid = 'pg_catalog.pg_authid'::regclass
        AND refobjid = role_row.oid AND deptype = 'o'
    ) THEN
      RAISE EXCEPTION USING ERRCODE = '42501',
        MESSAGE = 'runtime_config_role_owns_objects:' || role_name || ' ; see docs/runbooks/runtime-config-postgres-platform.md#role-model';
    END IF;
  END LOOP;
END $$;

CREATE SCHEMA IF NOT EXISTS alloyium_runtime_config;

DO $$ BEGIN
  CREATE TYPE alloyium_runtime_config.revision_state AS ENUM
    ('draft', 'validated', 'committed', 'active', 'superseded', 'failed');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE alloyium_runtime_config.acl_effect AS ENUM ('allow', 'deny');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

DO $$ BEGIN
  CREATE TYPE alloyium_runtime_config.migration_mode AS ENUM
    ('legacy', 'shadow', 'intersection', 'store');
EXCEPTION WHEN duplicate_object THEN NULL;
END $$;

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.schema_migration (
  migration_id text PRIMARY KEY,
  applied_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (migration_id ~ '^[0-9]{10}_[a-z0-9_]+$')
);

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.deployment (
  deployment_id text PRIMARY KEY,
  next_revision bigint NOT NULL DEFAULT 0 CHECK (next_revision >= 0),
  committed_revision bigint CHECK (committed_revision > 0),
  active_revision bigint CHECK (active_revision > 0),
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  updated_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  CHECK (deployment_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$')
);

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.revision (
  deployment_id text NOT NULL REFERENCES alloyium_runtime_config.deployment(deployment_id),
  revision bigint NOT NULL CHECK (revision > 0),
  parent_revision bigint,
  rollback_of_revision bigint,
  state alloyium_runtime_config.revision_state NOT NULL DEFAULT 'draft',
  schema_id text NOT NULL DEFAULT 'alloyium.runtime-config.v1',
  actor_id text NOT NULL,
  reason text NOT NULL,
  source_release text,
  source_commit text,
  artifact_digests jsonb NOT NULL DEFAULT '{}',
  request_id uuid NOT NULL,
  validated_content_sha256 text,
  snapshot_sha256 text,
  snapshot jsonb,
  created_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  validated_at timestamptz,
  committed_at timestamptz,
  activated_at timestamptz,
  failure_code text,
  PRIMARY KEY (deployment_id, revision),
  UNIQUE (deployment_id, request_id),
  FOREIGN KEY (deployment_id, parent_revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision),
  FOREIGN KEY (deployment_id, rollback_of_revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision),
  CHECK (actor_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
  CHECK (length(reason) BETWEEN 1 AND 2000),
  CHECK (source_commit IS NULL OR source_commit ~ '^[a-f0-9]{40,64}$'),
  CHECK (jsonb_typeof(artifact_digests) = 'object'),
  CHECK (validated_content_sha256 IS NULL OR validated_content_sha256 ~ '^[a-f0-9]{64}$'),
  CHECK (snapshot_sha256 IS NULL OR snapshot_sha256 ~ '^[a-f0-9]{64}$'),
  CHECK ((state IN ('draft', 'validated')) OR (snapshot IS NOT NULL AND snapshot_sha256 IS NOT NULL)),
  CHECK (parent_revision IS NULL OR parent_revision < revision),
  CHECK (rollback_of_revision IS NULL OR rollback_of_revision < revision)
);

ALTER TABLE alloyium_runtime_config.revision
  ADD COLUMN IF NOT EXISTS artifact_digests jsonb NOT NULL DEFAULT '{}';
ALTER TABLE alloyium_runtime_config.revision
  ADD COLUMN IF NOT EXISTS validated_content_sha256 text;

ALTER TABLE alloyium_runtime_config.deployment
  DROP CONSTRAINT IF EXISTS deployment_committed_revision_fk;
ALTER TABLE alloyium_runtime_config.deployment
  ADD CONSTRAINT deployment_committed_revision_fk
  FOREIGN KEY (deployment_id, committed_revision)
  REFERENCES alloyium_runtime_config.revision(deployment_id, revision)
  DEFERRABLE INITIALLY DEFERRED;

ALTER TABLE alloyium_runtime_config.deployment
  DROP CONSTRAINT IF EXISTS deployment_active_revision_fk;
ALTER TABLE alloyium_runtime_config.deployment
  ADD CONSTRAINT deployment_active_revision_fk
  FOREIGN KEY (deployment_id, active_revision)
  REFERENCES alloyium_runtime_config.revision(deployment_id, revision)
  DEFERRABLE INITIALLY DEFERRED;

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.runtime_policy (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  authorization_stale_after_ms integer NOT NULL CHECK (authorization_stale_after_ms BETWEEN 0 AND 2147483647),
  configuration_stale_after_ms integer NOT NULL CHECK (configuration_stale_after_ms BETWEEN 0 AND 2147483647),
  project_registry_mode alloyium_runtime_config.migration_mode NOT NULL,
  PRIMARY KEY (deployment_id, revision),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE
);

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.migration_surface (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  surface text NOT NULL,
  mode alloyium_runtime_config.migration_mode NOT NULL,
  PRIMARY KEY (deployment_id, revision, surface),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE,
  CHECK (surface ~ '^[a-z0-9][a-z0-9._/-]{0,191}$')
);

CREATE OR REPLACE FUNCTION alloyium_runtime_config.valid_pattern(value text)
RETURNS boolean
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT value = '*'
    OR (length(value) <= 256 AND value ~ '^[A-Za-z0-9][A-Za-z0-9._/:@+-]{0,255}$')
    OR (length(value) <= 256 AND value ~ '^[A-Za-z0-9][A-Za-z0-9._/:@+-]{0,254}\*$')
$$;

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.config_entry (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  entry_id text NOT NULL,
  config_key text NOT NULL,
  config_value jsonb NOT NULL,
  subject_pattern text NOT NULL DEFAULT '*',
  target_pattern text NOT NULL DEFAULT '*',
  valid_from timestamptz,
  valid_until timestamptz,
  actor_id text NOT NULL,
  reason text NOT NULL,
  source_ref text,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (deployment_id, revision, entry_id),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE,
  CHECK (entry_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
  CHECK (config_key ~ '^[a-z0-9][a-z0-9._/-]{0,191}$'),
  CHECK (config_key !~* '(secret|password|private[_-]?key|credential|token)'),
  CHECK (alloyium_runtime_config.valid_pattern(subject_pattern)),
  CHECK (alloyium_runtime_config.valid_pattern(target_pattern)),
  CHECK (valid_until IS NULL OR valid_from IS NULL OR valid_until > valid_from),
  CHECK (length(reason) BETWEEN 1 AND 2000)
);

CREATE OR REPLACE FUNCTION alloyium_runtime_config.sensitive_config_text(value text)
RETURNS boolean
LANGUAGE plpgsql
IMMUTABLE
AS $$
DECLARE
  candidate text := btrim(value);
  decoded text;
  decoded_bytes bytea;
  position integer;
  padding integer;
  decoded_layers integer := 0;
  remaining integer := octet_length(candidate) + 1;
BEGIN
  WHILE remaining > 0 LOOP
    IF candidate ~* '(-----BEGIN [A-Z0-9 ]*PRIVATE KEY-----|\m(bearer|basic)\s+[A-Za-z0-9+/_=-]{8,}|\m(password|passwd|pwd|secret|token|api[_-]?key|client[_-]?secret)\s*[:=]\s*[^[:space:]]+|[A-Za-z][A-Za-z0-9+.-]*://[^[:space:]/@:]+:[^[:space:]/@]+@)'
      OR candidate ~ '^eyJ[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}\.[A-Za-z0-9_-]{8,}$'
      OR (decoded_layers > 0 AND candidate ~* '(^|[^a-z0-9])(api[_-]?key|access[_-]?key|secret|password|passwd|pwd|private[_-]?key|credential|token|authorization|auth[_-]?header|cookie|session[_-]?(id|key)|client[_-]?secret|bearer)([^a-z0-9]|$)')
    THEN
      RETURN true;
    END IF;
    decoded := NULL;
    BEGIN
      IF candidate ~ '%[0-9A-Fa-f]{2}' THEN
        decoded_bytes := ''::bytea;
        position := 1;
        WHILE position <= length(candidate) LOOP
          IF substr(candidate, position, 1) = '%' AND substr(candidate, position + 1, 2) ~ '^[0-9A-Fa-f]{2}$' THEN
            decoded_bytes := decoded_bytes || decode(substr(candidate, position + 1, 2), 'hex');
            position := position + 3;
          ELSE
            decoded_bytes := decoded_bytes || convert_to(substr(candidate, position, 1), 'UTF8');
            position := position + 1;
          END IF;
        END LOOP;
        decoded := convert_from(decoded_bytes, 'UTF8');
      END IF;
    EXCEPTION WHEN others THEN decoded := NULL;
    END;
    IF decoded IS NULL AND length(candidate) >= 16 AND length(candidate) % 2 = 0 AND candidate ~* '^[a-f0-9]+$' THEN
      BEGIN
        decoded := convert_from(decode(candidate, 'hex'), 'UTF8');
        decoded_bytes := convert_to(decoded, 'UTF8');
        IF EXISTS (
          SELECT 1 FROM generate_series(0, length(decoded_bytes) - 1) AS bytes(byte_position)
          WHERE get_byte(decoded_bytes, byte_position) NOT IN (9, 10, 13)
            AND get_byte(decoded_bytes, byte_position) NOT BETWEEN 32 AND 126
        ) THEN decoded := NULL; END IF;
      EXCEPTION WHEN others THEN decoded := NULL;
      END;
    END IF;
    IF decoded IS NULL AND length(candidate) >= 16 AND candidate ~ '^[A-Za-z0-9+/_-]+={0,2}$' THEN
      BEGIN
        padding := (4 - length(regexp_replace(candidate, '=+$', '')) % 4) % 4;
        IF length(regexp_replace(candidate, '=+$', '')) % 4 <> 1 THEN
          decoded := convert_from(decode(
            translate(regexp_replace(candidate, '=+$', ''), '-_', '+/') || repeat('=', padding),
            'base64'
          ), 'UTF8');
          decoded_bytes := convert_to(decoded, 'UTF8');
          IF EXISTS (
            SELECT 1 FROM generate_series(0, length(decoded_bytes) - 1) AS bytes(byte_position)
            WHERE get_byte(decoded_bytes, byte_position) NOT IN (9, 10, 13)
              AND get_byte(decoded_bytes, byte_position) NOT BETWEEN 32 AND 126
          ) THEN decoded := NULL; END IF;
        END IF;
      EXCEPTION WHEN others THEN decoded := NULL;
      END;
    END IF;
    IF decoded IS NULL OR decoded = candidate THEN RETURN false; END IF;
    -- Every accepted layer must shrink. This makes the input byte length a
    -- mathematical decode bound and rejects ambiguous non-shrinking encodings.
    IF octet_length(decoded) >= octet_length(candidate) THEN RETURN true; END IF;
    candidate := decoded;
    decoded_layers := decoded_layers + 1;
    remaining := remaining - 1;
  END LOOP;
  -- Reaching the bound means the value never stabilized. Reject it.
  RETURN true;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.contains_sensitive_config(value jsonb)
RETURNS boolean
LANGUAGE sql
IMMUTABLE
AS $$
  WITH RECURSIVE walk(key_name, item) AS (
    SELECT NULL::text, value
    UNION ALL
    SELECT child.key_name, child.item
    FROM walk
    CROSS JOIN LATERAL (
      SELECT entry.key AS key_name, entry.value AS item
      FROM jsonb_each(CASE WHEN jsonb_typeof(walk.item) = 'object' THEN walk.item ELSE '{}'::jsonb END) entry
      UNION ALL
      SELECT NULL::text, element.value
      FROM jsonb_array_elements(CASE WHEN jsonb_typeof(walk.item) = 'array' THEN walk.item ELSE '[]'::jsonb END) element
    ) child
  )
  SELECT COALESCE(bool_or(
    COALESCE(key_name, '') ~* '(^|[^a-z0-9])(api[_-]?key|access[_-]?key|secret|password|passwd|pwd|private[_-]?key|credential|token|authorization|auth[_-]?header|cookie|session[_-]?(id|key)|client[_-]?secret|bearer)([^a-z0-9]|$)'
    OR (jsonb_typeof(item) = 'string' AND alloyium_runtime_config.sensitive_config_text(item #>> '{}'))
  ), false)
  FROM walk
$$;

ALTER TABLE alloyium_runtime_config.config_entry
  DROP CONSTRAINT IF EXISTS runtime_config_value_non_secret;
ALTER TABLE alloyium_runtime_config.config_entry
  ADD CONSTRAINT runtime_config_value_non_secret
  CHECK (NOT alloyium_runtime_config.contains_sensitive_config(config_value));

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.project_registry (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  project_id text NOT NULL,
  external_id bigint,
  project_name text NOT NULL,
  repository_url text NOT NULL,
  base_ref text NOT NULL,
  branch_policy_ref text NOT NULL,
  workspace_selector text NOT NULL,
  role_access text[] NOT NULL DEFAULT '{}',
  enabled boolean NOT NULL DEFAULT true,
  valid_from timestamptz,
  valid_until timestamptz,
  actor_id text NOT NULL,
  reason text NOT NULL,
  source_ref text,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (deployment_id, revision, project_id),
  -- NULLS DISTINCT (the PostgreSQL default) on purpose. external_id is the Taskboard project
  -- id and the column is nullable: a project with no Taskboard counterpart has no id, and two
  -- projects that both lack one are not duplicates. NULLS NOT DISTINCT collapsed them, so a
  -- revision could hold at most one such project while validateRuntimeConfigSnapshot
  -- deliberately skips the uniqueness check for nulls -- the same store-vs-validator
  -- divergence this migration is being fixed for.
  UNIQUE (deployment_id, revision, external_id),
  UNIQUE (deployment_id, revision, repository_url),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE,
  CHECK (project_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
  CHECK (external_id IS NULL OR external_id > 0),
  CHECK (length(project_name) BETWEEN 1 AND 160),
  CHECK (repository_url ~ '^(https?|ssh)://' OR repository_url ~ '^[A-Za-z0-9._-]+@[^:[:space:]]+:[^[:space:]]+$'),
  CHECK (valid_until IS NULL OR valid_from IS NULL OR valid_until > valid_from),
  CHECK (length(reason) BETWEEN 1 AND 2000)
);

-- The UNIQUE above lives inside CREATE TABLE IF NOT EXISTS, which is a no-op on a database
-- that already ran this migration -- so changing it there alone leaves every upgraded database
-- on the old NULLS NOT DISTINCT semantics while `migrate` still exits 0. Re-assert it here in
-- the same DROP-then-ADD idiom the rest of this file uses, so the fix actually reaches an
-- existing deployment. Fresh-schema CI cannot catch this class; tests/runtime_config_postgres
-- applies base->head on one database for exactly that reason.
ALTER TABLE alloyium_runtime_config.project_registry
  DROP CONSTRAINT IF EXISTS project_registry_deployment_id_revision_external_id_key;
ALTER TABLE alloyium_runtime_config.project_registry
  ADD CONSTRAINT project_registry_deployment_id_revision_external_id_key
  UNIQUE (deployment_id, revision, external_id);

ALTER TABLE alloyium_runtime_config.project_registry
  DROP CONSTRAINT IF EXISTS project_registry_repository_url_check;
ALTER TABLE alloyium_runtime_config.project_registry
  DROP CONSTRAINT IF EXISTS runtime_config_repository_url_safe;
ALTER TABLE alloyium_runtime_config.project_registry
  ADD CONSTRAINT runtime_config_repository_url_safe CHECK (
    repository_url !~ '[?#]'
    AND (
      repository_url ~ '^(https?|ssh)://[^/@[:space:]]+(/[^[:space:]]*)?$'
      OR repository_url ~ '^[A-Za-z0-9._-]+@[^:[:space:]]+:[^?#[:space:]]+$'
    )
    AND repository_url !~ '^(https?|ssh)://[^/[:space:]]+@'
  );

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.acl_rule (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  rule_id text NOT NULL,
  subject_pattern text NOT NULL,
  target_pattern text NOT NULL,
  capability_pattern text NOT NULL,
  effect alloyium_runtime_config.acl_effect NOT NULL,
  valid_from timestamptz,
  valid_until timestamptz,
  actor_id text NOT NULL,
  reason text NOT NULL,
  source_ref text,
  recorded_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  PRIMARY KEY (deployment_id, revision, rule_id),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE,
  CHECK (rule_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$'),
  CHECK (alloyium_runtime_config.valid_pattern(subject_pattern)),
  CHECK (alloyium_runtime_config.valid_pattern(target_pattern)),
  CHECK (alloyium_runtime_config.valid_pattern(capability_pattern)),
  CHECK (valid_until IS NULL OR valid_from IS NULL OR valid_until > valid_from),
  CHECK (length(reason) BETWEEN 1 AND 2000)
);

CREATE OR REPLACE FUNCTION alloyium_runtime_config.valid_artifact_digests(value jsonb)
RETURNS boolean
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT jsonb_typeof(value) = 'object' AND NOT EXISTS (
    SELECT 1 FROM jsonb_each_text(value) entry
    WHERE entry.key !~ '^[a-z0-9][a-z0-9._-]{0,127}$'
      OR entry.value !~ '^[a-f0-9]{64}$'
  )
$$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.valid_role_access(value text[])
RETURNS boolean
LANGUAGE sql
IMMUTABLE
AS $$
  SELECT value IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM unnest(value) role_name
    WHERE role_name <> '*' AND role_name !~ '^[a-z0-9][a-z0-9._-]{0,127}$'
  )
$$;

ALTER TABLE alloyium_runtime_config.revision
  DROP CONSTRAINT IF EXISTS runtime_config_artifact_digests_valid;
ALTER TABLE alloyium_runtime_config.revision
  ADD CONSTRAINT runtime_config_artifact_digests_valid
  CHECK (alloyium_runtime_config.valid_artifact_digests(artifact_digests));
ALTER TABLE alloyium_runtime_config.revision
  DROP CONSTRAINT IF EXISTS runtime_config_source_release_valid;
ALTER TABLE alloyium_runtime_config.revision
  ADD CONSTRAINT runtime_config_source_release_valid
  CHECK (source_release IS NULL OR source_release ~ '^[a-z0-9][a-z0-9._-]{0,127}$');

ALTER TABLE alloyium_runtime_config.config_entry
  DROP CONSTRAINT IF EXISTS runtime_config_entry_provenance_valid;
ALTER TABLE alloyium_runtime_config.config_entry
  ADD CONSTRAINT runtime_config_entry_provenance_valid
  CHECK (actor_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$' AND length(btrim(reason)) BETWEEN 1 AND 2000);

ALTER TABLE alloyium_runtime_config.project_registry
  DROP CONSTRAINT IF EXISTS runtime_config_project_fields_valid;
ALTER TABLE alloyium_runtime_config.project_registry
  ADD CONSTRAINT runtime_config_project_fields_valid CHECK (
    actor_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$'
    AND length(btrim(reason)) BETWEEN 1 AND 2000
    AND base_ref ~ '^[A-Za-z0-9][A-Za-z0-9._/@+-]{0,254}$'
    AND position('..' IN base_ref) = 0
    AND length(branch_policy_ref) <= 512
    AND branch_policy_ref ~ '^[A-Za-z0-9][A-Za-z0-9._/:@+-]*$'
    AND length(workspace_selector) BETWEEN 1 AND 1000
    AND workspace_selector !~ '[[:cntrl:]]'
    AND (workspace_selector LIKE '/%'
      OR (length(workspace_selector) <= 512 AND workspace_selector ~ '^[A-Za-z0-9][A-Za-z0-9._/:@+-]*$'))
    AND position('/../' IN workspace_selector) = 0
    AND right(workspace_selector, 3) <> '/..'
    AND alloyium_runtime_config.valid_role_access(role_access)
  );

ALTER TABLE alloyium_runtime_config.acl_rule
  DROP CONSTRAINT IF EXISTS runtime_config_acl_provenance_valid;
ALTER TABLE alloyium_runtime_config.acl_rule
  ADD CONSTRAINT runtime_config_acl_provenance_valid
  CHECK (actor_id ~ '^[a-z0-9][a-z0-9._-]{0,127}$' AND length(btrim(reason)) BETWEEN 1 AND 2000);

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.projection_outbox (
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  expected_parent_revision bigint,
  state text NOT NULL DEFAULT 'pending',
  attempt_count integer NOT NULL DEFAULT 0,
  last_error_code text,
  next_attempt_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  claimed_by text,
  claimed_at timestamptz,
  claim_expires_at timestamptz,
  projected_at timestamptz,
  PRIMARY KEY (deployment_id, revision),
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision) ON DELETE CASCADE,
  CHECK (state IN ('pending', 'projecting', 'projected', 'failed')),
  CHECK (attempt_count >= 0)
);

ALTER TABLE alloyium_runtime_config.projection_outbox
  ADD COLUMN IF NOT EXISTS claimed_by text;
ALTER TABLE alloyium_runtime_config.projection_outbox
  ADD COLUMN IF NOT EXISTS claimed_at timestamptz;
ALTER TABLE alloyium_runtime_config.projection_outbox
  ADD COLUMN IF NOT EXISTS claim_expires_at timestamptz;

CREATE TABLE IF NOT EXISTS alloyium_runtime_config.audit_event (
  event_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
  deployment_id text NOT NULL,
  revision bigint NOT NULL,
  event_kind text NOT NULL,
  actor_id text NOT NULL,
  reason text NOT NULL,
  request_id uuid NOT NULL,
  occurred_at timestamptz NOT NULL DEFAULT clock_timestamp(),
  details jsonb NOT NULL DEFAULT '{}',
  before_sha256 text,
  after_sha256 text,
  previous_event_sha256 text,
  event_sha256 text NOT NULL,
  FOREIGN KEY (deployment_id, revision)
    REFERENCES alloyium_runtime_config.revision(deployment_id, revision),
  CHECK (event_kind IN ('drafted', 'validated', 'committed', 'projection_requested', 'activated', 'activation_failed', 'rollback_drafted')),
  CHECK (length(reason) BETWEEN 1 AND 2000),
  CHECK (before_sha256 IS NULL OR before_sha256 ~ '^[a-f0-9]{64}$'),
  CHECK (after_sha256 IS NULL OR after_sha256 ~ '^[a-f0-9]{64}$'),
  CHECK (previous_event_sha256 IS NULL OR previous_event_sha256 ~ '^[a-f0-9]{64}$'),
  CHECK (event_sha256 ~ '^[a-f0-9]{64}$')
);

CREATE UNIQUE INDEX IF NOT EXISTS runtime_config_audit_request_kind_idx
  ON alloyium_runtime_config.audit_event (deployment_id, request_id, event_kind);
CREATE UNIQUE INDEX IF NOT EXISTS runtime_config_audit_predecessor_idx
  ON alloyium_runtime_config.audit_event (deployment_id, COALESCE(previous_event_sha256, ''));

CREATE OR REPLACE FUNCTION alloyium_runtime_config.reject_frozen_revision_mutation()
RETURNS trigger
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE selected_state alloyium_runtime_config.revision_state;
BEGIN
  IF TG_OP <> 'INSERT' THEN
    SELECT state INTO selected_state
    FROM alloyium_runtime_config.revision
    WHERE deployment_id = OLD.deployment_id AND revision = OLD.revision
    FOR UPDATE;
    IF selected_state IS NULL OR selected_state <> 'draft' THEN
      RAISE EXCEPTION 'runtime_config_revision_frozen';
    END IF;
  END IF;
  IF TG_OP <> 'DELETE' AND (TG_OP = 'INSERT' OR (NEW.deployment_id, NEW.revision) IS DISTINCT FROM (OLD.deployment_id, OLD.revision)) THEN
    SELECT state INTO selected_state
    FROM alloyium_runtime_config.revision
    WHERE deployment_id = NEW.deployment_id AND revision = NEW.revision
    FOR UPDATE;
    IF selected_state IS NULL OR selected_state <> 'draft' THEN
      RAISE EXCEPTION 'runtime_config_revision_frozen';
    END IF;
  END IF;
  RETURN COALESCE(NEW, OLD);
END $$;

DO $$
DECLARE table_name text;
BEGIN
  FOREACH table_name IN ARRAY ARRAY['runtime_policy', 'migration_surface', 'config_entry', 'project_registry', 'acl_rule']
  LOOP
    EXECUTE format('DROP TRIGGER IF EXISTS reject_frozen_revision_mutation ON alloyium_runtime_config.%I', table_name);
    EXECUTE format(
      'CREATE TRIGGER reject_frozen_revision_mutation BEFORE INSERT OR UPDATE OR DELETE ON alloyium_runtime_config.%I FOR EACH ROW EXECUTE FUNCTION alloyium_runtime_config.reject_frozen_revision_mutation()',
      table_name
    );
  END LOOP;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.protect_revision_evidence()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  IF TG_OP = 'INSERT' THEN
    IF NEW.state <> 'draft'
      OR NEW.snapshot IS NOT NULL
      OR NEW.snapshot_sha256 IS NOT NULL
      OR NEW.validated_content_sha256 IS NOT NULL
      OR NEW.validated_at IS NOT NULL
      OR NEW.committed_at IS NOT NULL
      OR NEW.activated_at IS NOT NULL
      OR NEW.failure_code IS NOT NULL
    THEN RAISE EXCEPTION 'runtime_config_revision_insert_must_be_draft'; END IF;
    RETURN NEW;
  END IF;
  IF TG_OP = 'DELETE' THEN RAISE EXCEPTION 'runtime_config_revision_evidence_immutable'; END IF;
  IF (OLD.deployment_id, OLD.revision, OLD.parent_revision, OLD.rollback_of_revision, OLD.schema_id,
      OLD.actor_id, OLD.reason, OLD.source_release, OLD.source_commit, OLD.artifact_digests,
      OLD.request_id, OLD.created_at)
    IS DISTINCT FROM
     (NEW.deployment_id, NEW.revision, NEW.parent_revision, NEW.rollback_of_revision, NEW.schema_id,
      NEW.actor_id, NEW.reason, NEW.source_release, NEW.source_commit, NEW.artifact_digests,
      NEW.request_id, NEW.created_at)
  THEN RAISE EXCEPTION 'runtime_config_revision_provenance_immutable'; END IF;
  IF NOT (
    (OLD.state = 'draft' AND NEW.state IN ('draft', 'validated'))
    OR (OLD.state = 'validated' AND NEW.state IN ('draft', 'validated', 'committed'))
    OR (OLD.state = 'committed' AND NEW.state IN ('committed', 'active', 'failed'))
    OR (OLD.state = 'failed' AND NEW.state IN ('failed', 'active'))
    OR (OLD.state = 'active' AND NEW.state IN ('active', 'superseded'))
    OR (OLD.state = 'superseded' AND NEW.state = 'superseded')
  ) THEN RAISE EXCEPTION 'runtime_config_revision_transition_invalid'; END IF;
  IF OLD.state NOT IN ('draft', 'validated') AND (
    OLD.snapshot IS DISTINCT FROM NEW.snapshot
    OR OLD.snapshot_sha256 IS DISTINCT FROM NEW.snapshot_sha256
    OR OLD.validated_content_sha256 IS DISTINCT FROM NEW.validated_content_sha256
    OR OLD.committed_at IS DISTINCT FROM NEW.committed_at
  ) THEN RAISE EXCEPTION 'runtime_config_revision_evidence_immutable'; END IF;
  IF OLD.state = 'superseded' AND NEW IS DISTINCT FROM OLD THEN RAISE EXCEPTION 'runtime_config_revision_evidence_immutable'; END IF;
  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS protect_revision_evidence ON alloyium_runtime_config.revision;
CREATE TRIGGER protect_revision_evidence
BEFORE INSERT OR UPDATE OR DELETE ON alloyium_runtime_config.revision
FOR EACH ROW EXECUTE FUNCTION alloyium_runtime_config.protect_revision_evidence();

CREATE OR REPLACE FUNCTION alloyium_runtime_config.protect_outbox_evidence()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  IF TG_OP = 'DELETE' THEN RAISE EXCEPTION 'runtime_config_outbox_evidence_immutable'; END IF;
  IF TG_OP = 'INSERT' THEN
    IF NOT EXISTS (SELECT 1 FROM alloyium_runtime_config.revision r WHERE r.deployment_id=NEW.deployment_id AND r.revision=NEW.revision AND r.state IN ('committed','active'))
    THEN RAISE EXCEPTION 'runtime_config_outbox_revision_not_committed'; END IF;
    RETURN NEW;
  END IF;
  IF OLD.state = 'projected' AND NEW IS DISTINCT FROM OLD THEN
    IF NEW.state = 'pending'
      AND (OLD.deployment_id, OLD.revision, OLD.expected_parent_revision) IS NOT DISTINCT FROM (NEW.deployment_id, NEW.revision, NEW.expected_parent_revision)
      AND NEW.attempt_count = OLD.attempt_count
      AND NEW.claimed_by IS NULL
      AND NEW.claimed_at IS NULL
      AND NEW.claim_expires_at IS NULL
      AND NEW.projected_at IS NULL
      AND NEW.last_error_code IS NULL
    THEN RETURN NEW; END IF;
    RAISE EXCEPTION 'runtime_config_outbox_evidence_immutable';
  END IF;
  IF (OLD.deployment_id, OLD.revision, OLD.expected_parent_revision) IS DISTINCT FROM (NEW.deployment_id, NEW.revision, NEW.expected_parent_revision)
  THEN RAISE EXCEPTION 'runtime_config_outbox_identity_immutable'; END IF;
  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS protect_outbox_evidence ON alloyium_runtime_config.projection_outbox;
CREATE TRIGGER protect_outbox_evidence
BEFORE INSERT OR UPDATE OR DELETE ON alloyium_runtime_config.projection_outbox
FOR EACH ROW EXECUTE FUNCTION alloyium_runtime_config.protect_outbox_evidence();

CREATE OR REPLACE FUNCTION alloyium_runtime_config.reject_audit_mutation()
RETURNS trigger
LANGUAGE plpgsql
AS $$ BEGIN RAISE EXCEPTION 'runtime_config_audit_immutable'; END $$;

DROP TRIGGER IF EXISTS reject_audit_mutation ON alloyium_runtime_config.audit_event;
CREATE TRIGGER reject_audit_mutation BEFORE UPDATE OR DELETE ON alloyium_runtime_config.audit_event
FOR EACH ROW EXECUTE FUNCTION alloyium_runtime_config.reject_audit_mutation();

CREATE OR REPLACE FUNCTION alloyium_runtime_config.protect_audit_request_id()
RETURNS trigger
LANGUAGE plpgsql
AS $$
BEGIN
  PERFORM deployment_id FROM alloyium_runtime_config.deployment
  WHERE deployment_id = NEW.deployment_id FOR UPDATE;
  IF EXISTS (
    SELECT 1 FROM alloyium_runtime_config.audit_event
    WHERE deployment_id = NEW.deployment_id
      AND request_id = NEW.request_id
      AND revision <> NEW.revision
  ) THEN
    RAISE EXCEPTION 'runtime_config_request_id_conflict';
  END IF;
  RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS protect_audit_request_id ON alloyium_runtime_config.audit_event;
CREATE TRIGGER protect_audit_request_id BEFORE INSERT ON alloyium_runtime_config.audit_event
FOR EACH ROW EXECUTE FUNCTION alloyium_runtime_config.protect_audit_request_id();

CREATE OR REPLACE FUNCTION alloyium_runtime_config.iso8601_utc(value timestamptz)
RETURNS text
LANGUAGE sql
IMMUTABLE
STRICT
AS $$
  SELECT to_char(value AT TIME ZONE 'UTC', 'YYYY-MM-DD"T"HH24:MI:SS.MS"Z"')
$$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.expected_revision_content(
  selected_deployment_id text,
  selected_revision bigint
)
RETURNS jsonb
LANGUAGE plpgsql
STABLE
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  revision_row alloyium_runtime_config.revision%ROWTYPE;
  policy_row alloyium_runtime_config.runtime_policy%ROWTYPE;
  result jsonb;
BEGIN
  SELECT * INTO STRICT revision_row
  FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  SELECT * INTO STRICT policy_row
  FROM alloyium_runtime_config.runtime_policy
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;

  result := jsonb_build_object(
    'schema', revision_row.schema_id,
    'deployment_id', revision_row.deployment_id,
    'revision', revision_row.revision,
    'parent_revision', revision_row.parent_revision,
    'freshness', jsonb_build_object(
      'authorization_stale_after_ms', policy_row.authorization_stale_after_ms,
      'configuration_stale_after_ms', policy_row.configuration_stale_after_ms
    ),
    'migration', jsonb_build_object(
      'project_registry', policy_row.project_registry_mode::text,
      'surfaces', COALESCE((
        SELECT jsonb_object_agg(surface, to_jsonb(mode::text) ORDER BY surface COLLATE "C")
        FROM alloyium_runtime_config.migration_surface
        WHERE deployment_id = selected_deployment_id AND revision = selected_revision
      ), '{}'::jsonb)
    ),
    'config', COALESCE((
      SELECT jsonb_agg(item ORDER BY config_key COLLATE "C", entry_id COLLATE "C")
      FROM (
        SELECT config_key, entry_id,
          jsonb_build_object(
            'entry_id', entry_id,
            'key', config_key,
            'value', config_value,
            'provenance', jsonb_build_object(
              'actor_id', actor_id,
              'reason', reason,
              'recorded_at', alloyium_runtime_config.iso8601_utc(recorded_at)
            ) || CASE WHEN source_ref IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('source_ref', source_ref) END
          )
          || CASE WHEN subject_pattern = '*' THEN '{}'::jsonb ELSE jsonb_build_object('subject_pattern', subject_pattern) END
          || CASE WHEN target_pattern = '*' THEN '{}'::jsonb ELSE jsonb_build_object('target_pattern', target_pattern) END
          || CASE WHEN valid_from IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_from', alloyium_runtime_config.iso8601_utc(valid_from)) END
          || CASE WHEN valid_until IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_until', alloyium_runtime_config.iso8601_utc(valid_until)) END AS item
        FROM alloyium_runtime_config.config_entry
        WHERE deployment_id = selected_deployment_id AND revision = selected_revision
      ) compiled_config
    ), '[]'::jsonb),
    'projects', COALESCE((
      SELECT jsonb_agg(item ORDER BY project_id COLLATE "C")
      FROM (
        SELECT project_id,
          jsonb_build_object(
            'project_id', project_id,
            'name', project_name,
            'repo_url', repository_url,
            'base_ref', base_ref,
            'policy_ref', branch_policy_ref,
            'workspace_selector', workspace_selector,
            'role_access', to_jsonb(ARRAY(
              SELECT role_name
              FROM (SELECT DISTINCT role_name FROM unnest(role_access) AS roles(role_name)) unique_roles
              ORDER BY role_name COLLATE "C"
            )),
            'enabled', enabled,
            'provenance', jsonb_build_object(
              'actor_id', actor_id,
              'reason', reason,
              'recorded_at', alloyium_runtime_config.iso8601_utc(recorded_at)
            ) || CASE WHEN source_ref IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('source_ref', source_ref) END
          )
          || CASE WHEN external_id IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('external_id', external_id) END
          || CASE WHEN valid_from IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_from', alloyium_runtime_config.iso8601_utc(valid_from)) END
          || CASE WHEN valid_until IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_until', alloyium_runtime_config.iso8601_utc(valid_until)) END AS item
        FROM alloyium_runtime_config.project_registry
        WHERE deployment_id = selected_deployment_id AND revision = selected_revision
      ) compiled_projects
    ), '[]'::jsonb),
    'acl_rules', COALESCE((
      SELECT jsonb_agg(item ORDER BY rule_id COLLATE "C")
      FROM (
        SELECT rule_id,
          jsonb_build_object(
            'rule_id', rule_id,
            'subject_pattern', subject_pattern,
            'target_pattern', target_pattern,
            'capability_pattern', capability_pattern,
            'effect', effect::text,
            'provenance', jsonb_build_object(
              'actor_id', actor_id,
              'reason', reason,
              'recorded_at', alloyium_runtime_config.iso8601_utc(recorded_at)
            ) || CASE WHEN source_ref IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('source_ref', source_ref) END
          )
          || CASE WHEN valid_from IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_from', alloyium_runtime_config.iso8601_utc(valid_from)) END
          || CASE WHEN valid_until IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('valid_until', alloyium_runtime_config.iso8601_utc(valid_until)) END AS item
        FROM alloyium_runtime_config.acl_rule
        WHERE deployment_id = selected_deployment_id AND revision = selected_revision
      ) compiled_rules
    ), '[]'::jsonb)
  );
  IF revision_row.rollback_of_revision IS NOT NULL THEN
    result := result || jsonb_build_object('rollback_of_revision', revision_row.rollback_of_revision);
  END IF;
  RETURN result;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.append_audit_event(
  selected_deployment_id text,
  selected_revision bigint,
  selected_event_kind text,
  selected_actor_id text,
  selected_reason text,
  selected_request_id uuid,
  selected_details jsonb,
  selected_before_sha256 text DEFAULT NULL,
  selected_after_sha256 text DEFAULT NULL
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  request_owner bigint;
  previous_hash text;
  new_event_id bigint;
  event_time timestamptz;
  event_payload jsonb;
  event_hash text;
BEGIN
  PERFORM deployment_id FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  SELECT revision INTO request_owner
  FROM alloyium_runtime_config.audit_event
  WHERE deployment_id = selected_deployment_id AND request_id = selected_request_id
  ORDER BY event_id LIMIT 1;
  IF request_owner IS NOT NULL AND request_owner <> selected_revision THEN
    RAISE EXCEPTION 'runtime_config_request_id_conflict';
  END IF;
  IF EXISTS (
    SELECT 1 FROM alloyium_runtime_config.audit_event
    WHERE deployment_id = selected_deployment_id
      AND revision = selected_revision
      AND request_id = selected_request_id
      AND event_kind = selected_event_kind
  ) THEN RETURN; END IF;
  SELECT event_sha256 INTO previous_hash
  FROM alloyium_runtime_config.audit_event
  WHERE deployment_id = selected_deployment_id
  ORDER BY event_id DESC LIMIT 1;
  SELECT nextval(pg_get_serial_sequence('alloyium_runtime_config.audit_event', 'event_id')), clock_timestamp()
  INTO new_event_id, event_time;
  event_payload := jsonb_build_object(
    'event_id', new_event_id::text,
    'deployment_id', selected_deployment_id,
    'revision', selected_revision,
    'event_kind', selected_event_kind,
    'actor_id', selected_actor_id,
    'reason', selected_reason,
    'request_id', selected_request_id::text,
    'occurred_at', alloyium_runtime_config.iso8601_utc(event_time),
    'details', COALESCE(selected_details, '{}'::jsonb),
    'before_sha256', selected_before_sha256,
    'after_sha256', selected_after_sha256,
    'previous_event_sha256', previous_hash
  );
  event_hash := encode(sha256(convert_to(event_payload::text, 'UTF8')), 'hex');
  INSERT INTO alloyium_runtime_config.audit_event
    (event_id, deployment_id, revision, event_kind, actor_id, reason, request_id, occurred_at,
     details, before_sha256, after_sha256, previous_event_sha256, event_sha256)
    OVERRIDING SYSTEM VALUE
  VALUES
    (new_event_id, selected_deployment_id, selected_revision, selected_event_kind, selected_actor_id,
     selected_reason, selected_request_id, event_time, COALESCE(selected_details, '{}'::jsonb),
     selected_before_sha256, selected_after_sha256, previous_hash, event_hash);
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.author_begin_revision(
  selected_deployment_id text,
  selected_actor_id text,
  selected_reason text,
  selected_request_id uuid,
  selected_clone_revision bigint DEFAULT NULL,
  selected_rollback_revision bigint DEFAULT NULL,
  selected_source_release text DEFAULT NULL,
  selected_source_commit text DEFAULT NULL,
  selected_artifact_digests jsonb DEFAULT '{}'::jsonb,
  initial_authorization_stale_after_ms integer DEFAULT NULL,
  initial_configuration_stale_after_ms integer DEFAULT NULL,
  initial_project_registry_mode alloyium_runtime_config.migration_mode DEFAULT NULL
)
RETURNS SETOF alloyium_runtime_config.revision
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  deployment_row alloyium_runtime_config.deployment%ROWTYPE;
  existing_row alloyium_runtime_config.revision%ROWTYPE;
  created_row alloyium_runtime_config.revision%ROWTYPE;
  new_revision bigint;
  clone_revision bigint;
BEGIN
  INSERT INTO alloyium_runtime_config.deployment (deployment_id)
  VALUES (selected_deployment_id) ON CONFLICT (deployment_id) DO NOTHING;
  SELECT * INTO STRICT deployment_row
  FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  SELECT * INTO existing_row
  FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND request_id = selected_request_id;
  IF FOUND THEN
    IF existing_row.actor_id <> selected_actor_id OR existing_row.reason <> selected_reason THEN
      RAISE EXCEPTION 'runtime_config_request_id_conflict';
    END IF;
    RETURN NEXT existing_row;
    RETURN;
  END IF;
  IF deployment_row.committed_revision IS DISTINCT FROM deployment_row.active_revision THEN
    RAISE EXCEPTION 'runtime_config_projection_pending';
  END IF;
  clone_revision := COALESCE(selected_clone_revision, deployment_row.active_revision);
  IF clone_revision IS NOT NULL AND NOT EXISTS (
    SELECT 1 FROM alloyium_runtime_config.revision
    WHERE deployment_id = selected_deployment_id AND revision = clone_revision AND snapshot IS NOT NULL
  ) THEN RAISE EXCEPTION 'runtime_config_clone_source_missing'; END IF;
  IF clone_revision IS NULL AND (
    initial_authorization_stale_after_ms IS NULL
    OR initial_configuration_stale_after_ms IS NULL
    OR initial_project_registry_mode IS NULL
  ) THEN RAISE EXCEPTION 'runtime_config_initial_policy_required'; END IF;
  new_revision := deployment_row.next_revision + 1;
  UPDATE alloyium_runtime_config.deployment
  SET next_revision = new_revision, updated_at = clock_timestamp()
  WHERE deployment_id = selected_deployment_id;
  INSERT INTO alloyium_runtime_config.revision
    (deployment_id, revision, parent_revision, rollback_of_revision, actor_id, reason,
     source_release, source_commit, artifact_digests, request_id)
  VALUES
    (selected_deployment_id, new_revision, deployment_row.active_revision, selected_rollback_revision,
     selected_actor_id, selected_reason, selected_source_release, selected_source_commit,
     COALESCE(selected_artifact_digests, '{}'::jsonb), selected_request_id)
  RETURNING * INTO created_row;
  IF clone_revision IS NULL THEN
    INSERT INTO alloyium_runtime_config.runtime_policy
      (deployment_id, revision, authorization_stale_after_ms, configuration_stale_after_ms, project_registry_mode)
    VALUES
      (selected_deployment_id, new_revision, initial_authorization_stale_after_ms,
       initial_configuration_stale_after_ms, initial_project_registry_mode);
  ELSE
    INSERT INTO alloyium_runtime_config.runtime_policy
      SELECT deployment_id, new_revision, authorization_stale_after_ms, configuration_stale_after_ms, project_registry_mode
      FROM alloyium_runtime_config.runtime_policy
      WHERE deployment_id = selected_deployment_id AND revision = clone_revision;
    INSERT INTO alloyium_runtime_config.migration_surface
      SELECT deployment_id, new_revision, surface, mode FROM alloyium_runtime_config.migration_surface
      WHERE deployment_id = selected_deployment_id AND revision = clone_revision;
    INSERT INTO alloyium_runtime_config.config_entry
      SELECT deployment_id, new_revision, entry_id, config_key, config_value, subject_pattern, target_pattern,
        valid_from, valid_until, actor_id, reason, source_ref, recorded_at
      FROM alloyium_runtime_config.config_entry
      WHERE deployment_id = selected_deployment_id AND revision = clone_revision;
    INSERT INTO alloyium_runtime_config.project_registry
      SELECT deployment_id, new_revision, project_id, external_id, project_name, repository_url, base_ref,
        branch_policy_ref, workspace_selector, role_access, enabled, valid_from, valid_until, actor_id, reason,
        source_ref, recorded_at
      FROM alloyium_runtime_config.project_registry
      WHERE deployment_id = selected_deployment_id AND revision = clone_revision;
    INSERT INTO alloyium_runtime_config.acl_rule
      SELECT deployment_id, new_revision, rule_id, subject_pattern, target_pattern, capability_pattern, effect,
        valid_from, valid_until, actor_id, reason, source_ref, recorded_at
      FROM alloyium_runtime_config.acl_rule
      WHERE deployment_id = selected_deployment_id AND revision = clone_revision;
  END IF;
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, new_revision,
    CASE WHEN selected_rollback_revision IS NULL THEN 'drafted' ELSE 'rollback_drafted' END,
    selected_actor_id, selected_reason, selected_request_id,
    jsonb_build_object('parent_revision', deployment_row.active_revision, 'rollback_of_revision', selected_rollback_revision)
  );
  RETURN NEXT created_row;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.author_invalidate_revision(
  selected_deployment_id text,
  selected_revision bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
BEGIN
  PERFORM 1 FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision
    AND state IN ('draft', 'validated') FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_revision_not_mutable'; END IF;
  UPDATE alloyium_runtime_config.revision
  SET state = 'draft', validated_at = NULL, validated_content_sha256 = NULL
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.author_validate_revision(
  selected_deployment_id text,
  selected_revision bigint,
  selected_validated_at timestamptz,
  canonical_content text
)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  revision_row alloyium_runtime_config.revision%ROWTYPE;
  expected_content jsonb;
  content_hash text;
BEGIN
  PERFORM 1 FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  SELECT * INTO STRICT revision_row FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision FOR UPDATE;
  IF revision_row.state NOT IN ('draft', 'validated') THEN RAISE EXCEPTION 'runtime_config_revision_not_mutable'; END IF;
  expected_content := alloyium_runtime_config.expected_revision_content(selected_deployment_id, selected_revision);
  IF canonical_content::jsonb IS DISTINCT FROM expected_content THEN
    RAISE EXCEPTION 'runtime_config_validation_content_mismatch';
  END IF;
  content_hash := encode(sha256(convert_to(canonical_content, 'UTF8')), 'hex');
  UPDATE alloyium_runtime_config.revision
  SET state = 'validated', validated_at = selected_validated_at, validated_content_sha256 = content_hash
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, selected_revision, 'validated', revision_row.actor_id, revision_row.reason,
    revision_row.request_id, jsonb_build_object('content_sha256', content_hash)
  );
  RETURN content_hash;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.author_commit_revision(
  canonical_snapshot text,
  canonical_content text,
  selected_actor_id text,
  selected_reason text
)
RETURNS text
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  supplied_snapshot jsonb := canonical_snapshot::jsonb;
  supplied_content jsonb := canonical_content::jsonb;
  selected_deployment_id text := supplied_snapshot->>'deployment_id';
  selected_revision bigint := (supplied_snapshot->>'revision')::bigint;
  expected_parent bigint := NULLIF(supplied_snapshot->>'parent_revision', '')::bigint;
  committed_time timestamptz := (supplied_snapshot->>'committed_at')::timestamptz;
  revision_row alloyium_runtime_config.revision%ROWTYPE;
  deployment_row alloyium_runtime_config.deployment%ROWTYPE;
  expected_snapshot jsonb;
  expected_publication jsonb;
  content_hash text;
  snapshot_hash text;
BEGIN
  SELECT * INTO STRICT deployment_row FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  IF deployment_row.committed_revision IS DISTINCT FROM expected_parent
    OR deployment_row.active_revision IS DISTINCT FROM expected_parent
  THEN RAISE EXCEPTION 'runtime_config_parent_conflict'; END IF;
  SELECT * INTO STRICT revision_row FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision FOR UPDATE;
  IF revision_row.state <> 'validated' THEN RAISE EXCEPTION 'runtime_config_revision_not_validated'; END IF;
  IF revision_row.parent_revision IS DISTINCT FROM expected_parent THEN RAISE EXCEPTION 'runtime_config_parent_conflict'; END IF;
  IF supplied_snapshot->'publication'->>'actor_id' IS DISTINCT FROM selected_actor_id
    OR supplied_snapshot->'publication'->>'reason' IS DISTINCT FROM selected_reason
  THEN RAISE EXCEPTION 'runtime_config_publication_actor_mismatch'; END IF;
  expected_publication := jsonb_build_object(
    'actor_id', selected_actor_id,
    'reason', selected_reason,
    'request_id', supplied_snapshot->'publication'->>'request_id',
    'artifact_digests', revision_row.artifact_digests
  )
    || CASE WHEN revision_row.source_release IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('source_release', revision_row.source_release) END
    || CASE WHEN revision_row.source_commit IS NULL THEN '{}'::jsonb ELSE jsonb_build_object('source_commit', revision_row.source_commit) END;
  IF supplied_snapshot->'publication' IS DISTINCT FROM expected_publication THEN
    RAISE EXCEPTION 'runtime_config_publication_provenance_mismatch';
  END IF;
  expected_snapshot := alloyium_runtime_config.expected_revision_content(selected_deployment_id, selected_revision)
    || jsonb_build_object(
      'committed_at', supplied_snapshot->>'committed_at',
      'publication', expected_publication
    );
  IF supplied_snapshot IS DISTINCT FROM expected_snapshot THEN RAISE EXCEPTION 'runtime_config_commit_content_changed'; END IF;
  IF supplied_content IS DISTINCT FROM (supplied_snapshot - ARRAY['committed_at', 'publication']) THEN
    RAISE EXCEPTION 'runtime_config_validation_content_mismatch';
  END IF;
  content_hash := encode(sha256(convert_to(canonical_content, 'UTF8')), 'hex');
  IF revision_row.validated_content_sha256 IS DISTINCT FROM content_hash THEN
    RAISE EXCEPTION 'runtime_config_validation_stale';
  END IF;
  snapshot_hash := encode(sha256(convert_to(canonical_snapshot, 'UTF8')), 'hex');
  UPDATE alloyium_runtime_config.revision
  SET state = 'committed', committed_at = committed_time, snapshot = supplied_snapshot, snapshot_sha256 = snapshot_hash
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  UPDATE alloyium_runtime_config.deployment
  SET committed_revision = selected_revision, updated_at = clock_timestamp()
  WHERE deployment_id = selected_deployment_id
    AND committed_revision IS NOT DISTINCT FROM expected_parent
    AND active_revision IS NOT DISTINCT FROM expected_parent;
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_parent_conflict'; END IF;
  INSERT INTO alloyium_runtime_config.projection_outbox (deployment_id, revision, expected_parent_revision)
  VALUES (selected_deployment_id, selected_revision, expected_parent)
  ON CONFLICT (deployment_id, revision) DO UPDATE
    SET state = 'pending', next_attempt_at = clock_timestamp();
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, selected_revision, 'committed', selected_actor_id, selected_reason,
    (supplied_snapshot->'publication'->>'request_id')::uuid, '{}'::jsonb, NULL, snapshot_hash
  );
  RETURN snapshot_hash;
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.record_projection_success(
  selected_deployment_id text,
  selected_revision bigint,
  selected_snapshot_sha256 text,
  selected_activated_at timestamptz,
  selected_actor_id text,
  selected_reason text,
  selected_request_id uuid,
  selected_idempotent boolean,
  selected_claimed_by text DEFAULT NULL
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  deployment_row alloyium_runtime_config.deployment%ROWTYPE;
  revision_row alloyium_runtime_config.revision%ROWTYPE;
  outbox_row alloyium_runtime_config.projection_outbox%ROWTYPE;
BEGIN
  IF selected_claimed_by IS NULL OR btrim(selected_claimed_by) = '' THEN
    RAISE EXCEPTION 'runtime_config_projection_claim_required';
  END IF;
  SELECT * INTO STRICT deployment_row FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  SELECT * INTO STRICT revision_row FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision FOR UPDATE;
  IF revision_row.snapshot_sha256 IS DISTINCT FROM selected_snapshot_sha256
    OR revision_row.state NOT IN ('committed', 'active', 'failed')
  THEN RAISE EXCEPTION 'runtime_config_activation_receipt_invalid'; END IF;
  IF revision_row.snapshot->'publication'->>'actor_id' IS DISTINCT FROM selected_actor_id
    OR revision_row.snapshot->'publication'->>'reason' IS DISTINCT FROM selected_reason
    OR revision_row.snapshot->'publication'->>'request_id' IS DISTINCT FROM selected_request_id::text
  THEN RAISE EXCEPTION 'runtime_config_activation_receipt_invalid'; END IF;
  SELECT * INTO outbox_row FROM alloyium_runtime_config.projection_outbox
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision
  FOR UPDATE;
  IF NOT FOUND OR outbox_row.state <> 'projecting'
    OR outbox_row.claimed_by IS DISTINCT FROM selected_claimed_by
    OR outbox_row.claim_expires_at IS NULL
    OR outbox_row.claim_expires_at <= clock_timestamp()
  THEN RAISE EXCEPTION 'runtime_config_projection_claim_lost'; END IF;
  IF deployment_row.active_revision IS DISTINCT FROM revision_row.parent_revision
    AND deployment_row.active_revision IS DISTINCT FROM selected_revision
  THEN RAISE EXCEPTION 'runtime_config_activation_receipt_conflict'; END IF;
  IF deployment_row.active_revision IS DISTINCT FROM selected_revision
    AND deployment_row.committed_revision IS DISTINCT FROM selected_revision
  THEN RAISE EXCEPTION 'runtime_config_activation_receipt_conflict'; END IF;
  IF deployment_row.active_revision IS DISTINCT FROM selected_revision THEN
    UPDATE alloyium_runtime_config.revision SET state = 'superseded'
    WHERE deployment_id = selected_deployment_id AND revision = deployment_row.active_revision AND state = 'active';
    UPDATE alloyium_runtime_config.deployment
    SET active_revision = selected_revision, updated_at = clock_timestamp()
    WHERE deployment_id = selected_deployment_id AND committed_revision = selected_revision;
    IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_activation_receipt_conflict'; END IF;
  END IF;
  UPDATE alloyium_runtime_config.revision
  SET state = 'active', activated_at = selected_activated_at, failure_code = NULL
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  UPDATE alloyium_runtime_config.projection_outbox
  SET state = 'projected', projected_at = selected_activated_at, last_error_code = NULL,
    claimed_by = NULL, claim_expires_at = NULL
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, selected_revision, 'activated', selected_actor_id, selected_reason,
    selected_request_id, jsonb_build_object('idempotent', selected_idempotent), NULL, selected_snapshot_sha256
  );
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.record_projection_failure(
  selected_deployment_id text,
  selected_revision bigint,
  selected_error_code text,
  selected_retry_at timestamptz DEFAULT NULL,
  selected_claimed_by text DEFAULT NULL
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  revision_row alloyium_runtime_config.revision%ROWTYPE;
BEGIN
  IF selected_claimed_by IS NULL OR btrim(selected_claimed_by) = '' THEN
    RAISE EXCEPTION 'runtime_config_projection_claim_required';
  END IF;
  PERFORM 1 FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id FOR UPDATE;
  SELECT * INTO STRICT revision_row FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision FOR UPDATE;
  UPDATE alloyium_runtime_config.projection_outbox
  SET state = 'failed',
    last_error_code = selected_error_code,
    next_attempt_at = COALESCE(selected_retry_at, next_attempt_at),
    claimed_by = NULL,
    claim_expires_at = NULL
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision
    AND state = 'projecting' AND claimed_by = selected_claimed_by
    AND claim_expires_at > clock_timestamp();
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_projection_claim_lost'; END IF;
  UPDATE alloyium_runtime_config.revision
  SET failure_code = selected_error_code
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision;
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, selected_revision, 'activation_failed',
    COALESCE(revision_row.snapshot->'publication'->>'actor_id', revision_row.actor_id),
    COALESCE(revision_row.snapshot->'publication'->>'reason', revision_row.reason),
    COALESCE((revision_row.snapshot->'publication'->>'request_id')::uuid, revision_row.request_id),
    jsonb_build_object('error_code', selected_error_code), NULL, revision_row.snapshot_sha256
  );
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.author_request_projection_rebuild(
  selected_deployment_id text,
  selected_revision bigint,
  selected_actor_id text,
  selected_reason text,
  selected_request_id uuid
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
DECLARE
  revision_row alloyium_runtime_config.revision%ROWTYPE;
BEGIN
  PERFORM 1 FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id
    AND committed_revision = selected_revision
  FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_rebuild_requires_current_committed_revision'; END IF;
  SELECT * INTO STRICT revision_row FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision FOR UPDATE;
  IF revision_row.state NOT IN ('committed', 'active', 'failed') OR revision_row.snapshot IS NULL THEN
    RAISE EXCEPTION 'runtime_config_revision_not_committed';
  END IF;
  INSERT INTO alloyium_runtime_config.projection_outbox
    (deployment_id, revision, expected_parent_revision, state, next_attempt_at,
     claimed_by, claimed_at, claim_expires_at, last_error_code)
  VALUES
    (selected_deployment_id, selected_revision, revision_row.parent_revision, 'pending', clock_timestamp(),
     NULL, NULL, NULL, NULL)
  ON CONFLICT (deployment_id, revision) DO UPDATE SET
    expected_parent_revision = EXCLUDED.expected_parent_revision,
    state = 'pending', next_attempt_at = clock_timestamp(),
    claimed_by = NULL, claimed_at = NULL, claim_expires_at = NULL,
    projected_at = NULL, last_error_code = NULL;
  PERFORM alloyium_runtime_config.append_audit_event(
    selected_deployment_id, selected_revision, 'projection_requested', selected_actor_id, selected_reason,
    selected_request_id, '{}'::jsonb, NULL, revision_row.snapshot_sha256
  );
END $$;

CREATE OR REPLACE FUNCTION alloyium_runtime_config.claim_projection(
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
    WHERE d.committed_revision = o.revision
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

CREATE OR REPLACE FUNCTION alloyium_runtime_config.lock_current_committed_revision(
  selected_deployment_id text,
  selected_revision bigint
)
RETURNS void
LANGUAGE plpgsql
SECURITY DEFINER
SET search_path = pg_catalog, alloyium_runtime_config
AS $$
BEGIN
  PERFORM 1 FROM alloyium_runtime_config.deployment
  WHERE deployment_id = selected_deployment_id AND committed_revision = selected_revision
  FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_rebuild_requires_current_committed_revision'; END IF;
  PERFORM 1 FROM alloyium_runtime_config.revision
  WHERE deployment_id = selected_deployment_id AND revision = selected_revision
    AND state IN ('committed', 'active', 'failed') FOR UPDATE;
  IF NOT FOUND THEN RAISE EXCEPTION 'runtime_config_revision_not_committed'; END IF;
END $$;


REVOKE ALL ON ALL TABLES IN SCHEMA alloyium_runtime_config FROM PUBLIC;
GRANT USAGE ON SCHEMA alloyium_runtime_config TO alloyium_runtime_config_reader, alloyium_runtime_config_author, alloyium_runtime_config_projector;
GRANT SELECT ON ALL TABLES IN SCHEMA alloyium_runtime_config TO alloyium_runtime_config_reader;
REVOKE ALL ON alloyium_runtime_config.deployment, alloyium_runtime_config.revision,
  alloyium_runtime_config.projection_outbox, alloyium_runtime_config.audit_event
  FROM alloyium_runtime_config_author, alloyium_runtime_config_projector;
GRANT SELECT ON alloyium_runtime_config.deployment, alloyium_runtime_config.revision,
  alloyium_runtime_config.projection_outbox, alloyium_runtime_config.audit_event
  TO alloyium_runtime_config_author, alloyium_runtime_config_projector;
GRANT SELECT ON ALL TABLES IN SCHEMA alloyium_runtime_config TO alloyium_runtime_config_projector;
GRANT SELECT, INSERT, UPDATE, DELETE ON alloyium_runtime_config.runtime_policy, alloyium_runtime_config.migration_surface,
  alloyium_runtime_config.config_entry, alloyium_runtime_config.project_registry, alloyium_runtime_config.acl_rule TO alloyium_runtime_config_author;
REVOKE ALL ON ALL SEQUENCES IN SCHEMA alloyium_runtime_config FROM alloyium_runtime_config_author, alloyium_runtime_config_projector;

REVOKE ALL ON FUNCTION alloyium_runtime_config.append_audit_event(text,bigint,text,text,text,uuid,jsonb,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.author_begin_revision(text,text,text,uuid,bigint,bigint,text,text,jsonb,integer,integer,alloyium_runtime_config.migration_mode) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.author_invalidate_revision(text,bigint) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.author_validate_revision(text,bigint,timestamptz,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.author_commit_revision(text,text,text,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.author_request_projection_rebuild(text,bigint,text,text,uuid) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.record_projection_success(text,bigint,text,timestamptz,text,text,uuid,boolean,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.record_projection_failure(text,bigint,text,timestamptz,text) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.claim_projection(text,timestamptz,timestamptz) FROM PUBLIC;
REVOKE ALL ON FUNCTION alloyium_runtime_config.lock_current_committed_revision(text,bigint) FROM PUBLIC;

GRANT EXECUTE ON FUNCTION alloyium_runtime_config.author_begin_revision(text,text,text,uuid,bigint,bigint,text,text,jsonb,integer,integer,alloyium_runtime_config.migration_mode) TO alloyium_runtime_config_author;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.author_invalidate_revision(text,bigint) TO alloyium_runtime_config_author;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.author_validate_revision(text,bigint,timestamptz,text) TO alloyium_runtime_config_author;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.author_commit_revision(text,text,text,text) TO alloyium_runtime_config_author;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.author_request_projection_rebuild(text,bigint,text,text,uuid) TO alloyium_runtime_config_author;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.record_projection_success(text,bigint,text,timestamptz,text,text,uuid,boolean,text) TO alloyium_runtime_config_projector;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.record_projection_failure(text,bigint,text,timestamptz,text) TO alloyium_runtime_config_projector;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.claim_projection(text,timestamptz,timestamptz) TO alloyium_runtime_config_projector;
GRANT EXECUTE ON FUNCTION alloyium_runtime_config.lock_current_committed_revision(text,bigint) TO alloyium_runtime_config_author, alloyium_runtime_config_projector;

CREATE INDEX IF NOT EXISTS runtime_config_revision_state_idx
  ON alloyium_runtime_config.revision (deployment_id, state, revision DESC);
CREATE INDEX IF NOT EXISTS runtime_config_acl_subject_idx
  ON alloyium_runtime_config.acl_rule (deployment_id, revision, subject_pattern, effect);
CREATE INDEX IF NOT EXISTS runtime_config_project_external_idx
  ON alloyium_runtime_config.project_registry (deployment_id, revision, external_id);
DROP INDEX IF EXISTS alloyium_runtime_config.runtime_config_outbox_pending_idx;
CREATE INDEX runtime_config_outbox_pending_idx
  ON alloyium_runtime_config.projection_outbox (next_attempt_at, claim_expires_at)
  WHERE state IN ('pending', 'failed', 'projecting');
CREATE INDEX IF NOT EXISTS runtime_config_audit_revision_idx
  ON alloyium_runtime_config.audit_event (deployment_id, revision, event_id);

INSERT INTO alloyium_runtime_config.schema_migration (migration_id)
VALUES ('2026081401_runtime_config_plane')
ON CONFLICT (migration_id) DO NOTHING;

COMMIT;
