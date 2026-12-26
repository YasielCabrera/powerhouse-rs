-- One operation may occur at more than one physical offset after rewind.
CREATE INDEX ph_store_operation ON ph_store_events (document_id, branch, operation_id);
