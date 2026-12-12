DROP FUNCTION IF EXISTS tessera_rung_jobs_in_flight();
DROP FUNCTION IF EXISTS tessera_demoted_objects_due();
DROP FUNCTION IF EXISTS tessera_demotion_due();
DROP TABLE IF EXISTS rung_activity;
DROP TABLE IF EXISTS demand_events;
ALTER TABLE assets DROP COLUMN IF EXISTS demote_after_days;
DROP INDEX IF EXISTS jobs_one_rung_job;
DELETE FROM jobs WHERE kind IN ('materialize', 'demote');
ALTER TABLE jobs DROP CONSTRAINT jobs_kind_check;
ALTER TABLE jobs ADD CONSTRAINT jobs_kind_check CHECK (kind IN (
    'probe', 'fast_start', 'encode_chunk', 'package', 'commit'));
