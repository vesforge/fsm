-- Supports audit queries filtered by entity_id only.
CREATE INDEX IF NOT EXISTS idx_fsm_transitions_entity_id
    ON fsm_transitions (entity_id, created_at, id);
