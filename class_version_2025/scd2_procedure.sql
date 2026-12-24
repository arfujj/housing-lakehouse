-- First version, Boston University, December 2025. Kept as it was.
CREATE TABLE IF NOT EXISTS stg_dim_region_delta (
    regionname      VARCHAR(100),
    statename       VARCHAR(50),
    region_tier     VARCHAR(20),
    regiontype      VARCHAR(20),
    effectivedate   DATE
);

CREATE OR REPLACE PROCEDURE maintain_dim_region_scd2()
LANGUAGE plpgsql
AS $$
DECLARE
    r RECORD;
    existing RECORD;
    new_key INT;
BEGIN
    FOR r IN SELECT * FROM stg_dim_region_delta LOOP
        
        SELECT * INTO existing
        FROM dim_region
        WHERE regionname = r.regionname
          AND statename = r.statename
          AND iscurrent = TRUE;

        IF NOT FOUND THEN  
            SELECT COALESCE(MAX(regionkey), 0) + 1 INTO new_key FROM dim_region;

            INSERT INTO dim_region(regionkey, regionname, statename, region_tier, regiontype,
                                   startdate, enddate, iscurrent)
            VALUES (new_key, r.regionname, r.statename, r.region_tier, r.regiontype,
                    r.effectivedate, NULL, TRUE);

        ELSE
            IF existing.region_tier <> r.region_tier
               OR existing.regiontype <> r.regiontype THEN

                -- Close out old version
                UPDATE dim_region
                SET enddate = r.effectivedate - INTERVAL '1 day',
                    iscurrent = FALSE
                WHERE regionkey = existing.regionkey
                  AND iscurrent = TRUE;

                -- Insert new version
                SELECT COALESCE(MAX(regionkey), 0) + 1 INTO new_key FROM dim_region;

                INSERT INTO dim_region(regionkey, regionname, statename, region_tier, regiontype,
                                       startdate, enddate, iscurrent)
                VALUES (new_key, r.regionname, r.statename, r.region_tier, r.regiontype,
                        r.effectivedate, NULL, TRUE);

            END IF;
        END IF;

    END LOOP;

    TRUNCATE stg_dim_region_delta;

END $$;