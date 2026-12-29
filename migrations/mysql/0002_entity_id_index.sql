-- Supports audit queries filtered by entity_id only (re-running is tolerated by Migrate).
CREATE INDEX idx_fsm_transitions_entity_id
    ON fsm_transitions (entity_id, created_at, id);
