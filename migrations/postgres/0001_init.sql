CREATE TABLE IF NOT EXISTS fsm_instances (
    entity_type   VARCHAR(128) NOT NULL,
    entity_id     VARCHAR(128) NOT NULL,
    current_state VARCHAR(128) NOT NULL,
    version       BIGINT NOT NULL DEFAULT 1,
    metadata      JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at    TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (entity_type, entity_id)
);

CREATE INDEX IF NOT EXISTS idx_fsm_instances_state
    ON fsm_instances (entity_type, current_state);

CREATE TABLE IF NOT EXISTS fsm_transitions (
    id          VARCHAR(64) PRIMARY KEY,
    entity_type VARCHAR(128) NOT NULL,
    entity_id   VARCHAR(128) NOT NULL,
    from_state  VARCHAR(128) NOT NULL,
    event       VARCHAR(128) NOT NULL,
    to_state    VARCHAR(128) NOT NULL,
    version     BIGINT NOT NULL,
    actor       VARCHAR(255) NOT NULL DEFAULT '',
    reason      TEXT NOT NULL DEFAULT '',
    metadata    JSONB NOT NULL DEFAULT '{}'::jsonb,
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fsm_transitions_entity_version UNIQUE (entity_type, entity_id, version)
);

CREATE INDEX IF NOT EXISTS idx_fsm_transitions_entity_created
    ON fsm_transitions (entity_type, created_at, id);

CREATE INDEX IF NOT EXISTS idx_fsm_transitions_created
    ON fsm_transitions (created_at, id);
