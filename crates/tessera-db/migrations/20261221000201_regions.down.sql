ALTER TABLE tenants DROP CONSTRAINT IF EXISTS tenants_regions_allowed_valid;
ALTER TABLE connections DROP COLUMN IF EXISTS region;
