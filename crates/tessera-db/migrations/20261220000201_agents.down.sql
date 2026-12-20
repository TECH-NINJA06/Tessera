DROP FUNCTION IF EXISTS tessera_agent_authenticate(bytea);
DROP TABLE IF EXISTS agents;
DELETE FROM connections WHERE provider = 'agent';
ALTER TABLE connections DROP CONSTRAINT connections_provider_check;
ALTER TABLE connections ADD CONSTRAINT connections_provider_check
    CHECK (provider IN ('s3', 'r2', 'gcs', 'b2', 's3_compatible', 'fs', 'gdrive'));
