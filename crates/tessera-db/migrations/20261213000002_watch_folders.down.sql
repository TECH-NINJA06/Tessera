DROP FUNCTION IF EXISTS tessera_watch_due(integer);
ALTER TABLE assets DROP COLUMN IF EXISTS watch_folder_id;
DROP TABLE IF EXISTS watch_items;
DROP TABLE IF EXISTS watch_folders;
