-- Resources are stored as protojson documents. Only the columns needed to
-- address and order them are broken out, so adding fields to the API does not
-- require a schema change. saved_at changes on every Save of a workspace,
-- gateway, or model, but only when a task is first saved, and never on status
-- updates; lists are ordered by it, newest first.

CREATE TABLE IF NOT EXISTS tasks (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS tasks_saved_at_idx ON tasks (saved_at DESC, atespace, name);
CREATE INDEX IF NOT EXISTS tasks_atespace_saved_at_idx ON tasks (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS workspaces (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS workspaces_atespace_saved_at_idx ON workspaces (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS gateways (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS gateways_atespace_saved_at_idx ON gateways (atespace, saved_at DESC, name);

CREATE TABLE IF NOT EXISTS models (
    atespace text        NOT NULL,
    name     text        NOT NULL,
    data     jsonb       NOT NULL,
    saved_at timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
CREATE INDEX IF NOT EXISTS models_atespace_saved_at_idx ON models (atespace, saved_at DESC, name);

-- Leases backing the distributed Locker. Multiple shared ('S') leases may
-- coexist for the same key, whereas an exclusive ('X') lease requires no other
-- active leases for that key. Rows whose expires_at has passed are treated as
-- free and cleaned up on subsequent acquisitions.
CREATE TABLE IF NOT EXISTS locks (
    key        text        NOT NULL,
    token      text        NOT NULL,
    mode       text        NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X')),
    expires_at timestamptz NOT NULL,
    PRIMARY KEY (key, token)
);
ALTER TABLE locks ADD COLUMN IF NOT EXISTS mode text NOT NULL DEFAULT 'X' CHECK (mode IN ('S', 'X'));
-- Pre-release in-place upgrade from single-column PRIMARY KEY (key). Stop old
-- pre-RLock ax-server replicas before upgrading so they do not run legacy
-- `INSERT ... ON CONFLICT (key)` after locks_pkey moves to (key, token).
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_index i
        JOIN pg_class c ON c.oid = i.indrelid
        WHERE c.relname = 'locks' AND i.indisprimary AND i.indnatts = 1
    ) THEN
        ALTER TABLE locks DROP CONSTRAINT locks_pkey;
        ALTER TABLE locks ADD PRIMARY KEY (key, token);
    END IF;
END $$;

CREATE TABLE IF NOT EXISTS budgets (
    atespace          text        NOT NULL,
    name              text        NOT NULL,
    target_kind       text        NOT NULL,
    target_value      text        NOT NULL,
    target_uid        text        NOT NULL DEFAULT '',
    state             text        NOT NULL DEFAULT 'ACTIVE',
    limit_active_ms   bigint,
    warned_percent    integer     NOT NULL DEFAULT 0,
    next_threshold_ms bigint,
    version           bigint      NOT NULL DEFAULT 1,
    claim_until       timestamptz,
    data              jsonb       NOT NULL,
    saved_at          timestamptz NOT NULL,
    PRIMARY KEY (atespace, name)
);
ALTER TABLE budgets ADD COLUMN IF NOT EXISTS warned_percent integer NOT NULL DEFAULT 0;
ALTER TABLE budgets ADD COLUMN IF NOT EXISTS next_threshold_ms bigint;
UPDATE budgets
SET next_threshold_ms = limit_active_ms
WHERE next_threshold_ms IS NULL
  AND limit_active_ms IS NOT NULL
  AND state IN ('ACTIVE', 'WARNING');
CREATE INDEX IF NOT EXISTS budgets_atespace_saved_at_idx
    ON budgets (atespace, saved_at DESC, name);
CREATE UNIQUE INDEX IF NOT EXISTS budgets_task_unpinned_uniq
    ON budgets (atespace, target_value)
    WHERE target_kind = 'task' AND target_uid = '' AND state <> 'INACTIVE';
CREATE UNIQUE INDEX IF NOT EXISTS budgets_task_pinned_uniq
    ON budgets (atespace, target_uid)
    WHERE target_kind = 'task' AND target_uid <> '' AND state <> 'INACTIVE';
CREATE INDEX IF NOT EXISTS budgets_target_lookup_idx
    ON budgets (atespace, target_kind, target_uid, target_value)
    WHERE state <> 'INACTIVE';

CREATE TABLE IF NOT EXISTS actor_active_windows (
    atespace              text        NOT NULL,
    actor_uid             text        NOT NULL,
    task_name             text        NOT NULL,
    task_uid              text        NOT NULL,
    session_id            text        NOT NULL DEFAULT '',
    accumulated_active_ms bigint      NOT NULL DEFAULT 0,
    active_since          timestamptz,
    next_trigger_at       timestamptz,
    updated_at            timestamptz NOT NULL,
    PRIMARY KEY (atespace, actor_uid)
);
-- Pre-release in-place upgrade from projected_exhaustion_at -> next_trigger_at.
DO $$
BEGIN
    IF EXISTS (
        SELECT 1
        FROM pg_attribute
        WHERE attrelid = 'actor_active_windows'::regclass
          AND attname = 'projected_exhaustion_at'
          AND NOT attisdropped
    ) AND NOT EXISTS (
        SELECT 1
        FROM pg_attribute
        WHERE attrelid = 'actor_active_windows'::regclass
          AND attname = 'next_trigger_at'
          AND NOT attisdropped
    ) THEN
        ALTER TABLE actor_active_windows RENAME COLUMN projected_exhaustion_at TO next_trigger_at;
    END IF;
END $$;
ALTER TABLE actor_active_windows ADD COLUMN IF NOT EXISTS next_trigger_at timestamptz;
DROP INDEX IF EXISTS actor_active_windows_expiry_idx;
CREATE INDEX IF NOT EXISTS actor_active_windows_trigger_idx
    ON actor_active_windows (next_trigger_at)
    WHERE active_since IS NOT NULL AND next_trigger_at IS NOT NULL;
CREATE INDEX IF NOT EXISTS actor_active_windows_open_idx
    ON actor_active_windows (atespace, task_name)
    WHERE active_since IS NOT NULL;
CREATE INDEX IF NOT EXISTS actor_active_windows_session_idx
    ON actor_active_windows (atespace, session_id)
    WHERE session_id <> '';
CREATE INDEX IF NOT EXISTS actor_active_windows_task_uid_idx
    ON actor_active_windows (atespace, task_uid);
