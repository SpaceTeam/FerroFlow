-- Metadata that makes logged values understandable without knowing which node and field IDs a
-- particular run assigned. Rows logged before this migration have NULL in these columns.
ALTER TABLE field_logs ADD COLUMN node_name TEXT;
ALTER TABLE field_logs ADD COLUMN mapped_name TEXT;
ALTER TABLE field_logs ADD COLUMN field_kind TEXT;
ALTER TABLE field_logs ADD COLUMN data_type TEXT;
ALTER TABLE field_logs ADD COLUMN source TEXT;
