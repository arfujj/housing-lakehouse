-- First version, Boston University, December 2025. Kept as it was.
WITH monthly_housing AS (

    SELECT
        d.year,
        d.month,
        r.regionname,
        r.statename,
        AVG(f.medianprice) AS avg_home_price,
        AVG(f.price_yoy_) AS avg_housing_yoy
    FROM fact_housing_market f
    JOIN dim_date d 
        ON f.datekey = d.datekey
    JOIN dim_region r 
        ON f.regionkey = r.regionkey
    GROUP BY
        d.year, d.month, r.regionname, r.statename
),

economic_rates AS (
 
    SELECT
        d.year,
        d.month,
        AVG(e.fedfundsrate) AS avg_fed_rate,
        AVG(e.inflation_yoy_pct) AS avg_inflation
    FROM fact_economic_indicators e
    JOIN dim_date d 
        ON e.datekey = d.datekey
    GROUP BY
        d.year, d.month
),

combined AS (

    SELECT
        h.year,
        h.month,
        h.regionname,
        h.statename,
        h.avg_home_price,
        h.avg_housing_yoy,
        e.avg_fed_rate,
        e.avg_inflation
    FROM monthly_housing h
    JOIN economic_rates e
        ON h.year = e.year
       AND h.month = e.month
)

SELECT
    year,
    month,
    regionname,
    statename,
    avg_home_price,
    avg_housing_yoy,
    avg_fed_rate,


    LAG(avg_fed_rate) OVER (
        PARTITION BY regionname
        ORDER BY year, month
    ) AS prev_fed_rate,


    avg_fed_rate
      - LAG(avg_fed_rate) OVER (
          PARTITION BY regionname
          ORDER BY year, month
        ) AS fed_rate_change,


    RANK() OVER (
        PARTITION BY year, month
        ORDER BY avg_housing_yoy DESC
    ) AS housing_growth_rank

FROM combined
ORDER BY year, month, housing_growth_rank;