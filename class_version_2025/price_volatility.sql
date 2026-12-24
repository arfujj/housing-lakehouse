-- First version, Boston University, December 2025. Kept as it was.
WITH price_volatility AS (
    
    SELECT
        r.regionname,
        r.statename,
        r.region_tier,

        STDDEV(h.medianprice) AS price_volatility,

        AVG(h.price_mom_) AS avg_monthly_growth,

        AVG(h.price_yoy_) AS avg_yearly_growth,

        COUNT(*) AS data_points

    FROM fact_housing_market h
    JOIN dim_region r 
        ON h.regionkey = r.regionkey

    GROUP BY 
        r.regionname,
        r.statename,
        r.region_tier
),

ranked_volatility AS (

    /* STEP 2: Rank regions by volatility using a window function */
    SELECT
        *,
        RANK() OVER (ORDER BY price_volatility DESC) AS volatility_rank
    FROM price_volatility
)

-- STEP 3: Final output ordered by highest risk first
SELECT
    regionname,
    statename,
    region_tier,
    price_volatility,
    avg_monthly_growth,
    avg_yearly_growth,
    data_points,
    volatility_rank
FROM ranked_volatility
ORDER BY volatility_rank;