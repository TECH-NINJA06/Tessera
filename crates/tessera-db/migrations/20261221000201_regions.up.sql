-- Phase 3 week 30: second region, region pinning (spec: "Region pinning: a tenant can
-- restrict workers, shields and D3 to chosen regions; jobs never leave them").

-- A connection's home region: the Tessera region serving its bucket's region. Its
-- jobs run there, its Tier B/C renditions go to that region's D3 and the edge reads
-- through that region's shield. NULL: no regions configured.
ALTER TABLE connections ADD COLUMN region text
    CHECK (region ~ '^[a-z0-9-]{1,32}$');

-- tenants.regions_allowed (init) is the pin: empty means any region.
ALTER TABLE tenants ADD CONSTRAINT tenants_regions_allowed_valid
    CHECK (cardinality(regions_allowed) <= 16
           AND array_to_string(regions_allowed, ',') ~ '^([a-z0-9-]{1,32}(,[a-z0-9-]{1,32})*)?$');
