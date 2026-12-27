CREATE TABLE IF NOT EXISTS fsm_instances (
    entity_type   VARCHAR(128) NOT NULL,
    entity_id     VARCHAR(128) NOT NULL,
    current_state VARCHAR(128) NOT NULL,
    version       BIGINT NOT NULL DEFAULT 1,
    metadata      JSON NOT NULL,
    created_at    DATETIME(6) NOT NULL,
    updated_at    DATETIME(6) NOT NULL,
    PRIMARY KEY (entity_type, entity_id),
    INDEX idx_fsm_instances_state (entity_type, current_state)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

CREATE TABLE IF NOT EXISTS fsm_transitions (
    id          VARCHAR(64) NOT NULL PRIMARY KEY,
    entity_type VARCHAR(128) NOT NULL,
    entity_id   VARCHAR(128) NOT NULL,
    from_state  VARCHAR(128) NOT NULL,
    event       VARCHAR(128) NOT NULL,
    to_state    VARCHAR(128) NOT NULL,
    version     BIGINT NOT NULL,
    actor       VARCHAR(255) NOT NULL DEFAULT '',
    reason      TEXT NOT NULL,
    metadata    JSON NOT NULL,
    created_at  DATETIME(6) NOT NULL,
    UNIQUE KEY uq_fsm_transitions_entity_version (entity_type, entity_id, version),
    INDEX idx_fsm_transitions_entity_created (entity_type, created_at, id),
    INDEX idx_fsm_transitions_created (created_at, id)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;
