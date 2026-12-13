-- This file should undo anything in `up.sql`
ALTER TABLE field_logs DROP COLUMN source;
ALTER TABLE field_logs DROP COLUMN data_type;
ALTER TABLE field_logs DROP COLUMN field_kind;
ALTER TABLE field_logs DROP COLUMN mapped_name;
ALTER TABLE field_logs DROP COLUMN node_name;
