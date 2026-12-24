"""Step 5. Export the results and build the one page report. Every number on the page comes from the warehouse."""
import json

import duckdb
import polars as pl

from . import config

QUERIES = {
    "facts": """select count(*) as records, count(distinct metro_id) as metros, min(month_start)::varchar as first_month,
        max(month_start)::varchar as last_month from marts.fct_housing_month""",
    "revision": """select count(*) as metros, 100 * avg((abs(change_pct) > 1)::int) as over_1pct,
        100 * avg((change_pct < 0)::int) as lowered, median(abs(change_pct)) as typical_pct,
        count(*) filter (where same_factor_every_month) as fixed_factor, max(change_pct) as biggest_rise,
        min(change_pct) as biggest_cut from reports.rpt_revisions""",
    "revision_bins": """select greatest(-12, least(10, floor(change_pct)))::int as pct, count(*) as metros
        from reports.rpt_revisions group by 1 order by 1""",
    "examples": """select metro, old_latest, new_latest, change_pct from reports.rpt_revisions order by size_rank limit 5""",
    "inventory": "select * from reports.rpt_inventory_signal order by start_year, inventory_group",
    "history": """select e.month_start::varchar as month, median(f.growth_12m_pct) as growth, any_value(e.mortgage_rate_30y) as rate
        from marts.fct_economy_month e join marts.fct_housing_month f using (month_start)
        where f.growth_12m_pct is not null group by 1 order by 1""",
    "metros": """select m.metro, m.price_tier as tier, f.home_value as value, f.growth_12m_pct as growth,
        f.inventory_growth_12m_pct as inventory, f.days_to_pending as days, r.change_pct as revised
        from marts.fct_housing_month f join marts.dim_metro m using (metro_key) left join reports.rpt_revisions r on r.metro_id = f.metro_id
        where f.month_start = (select max(month_start) from marts.fct_housing_month) order by m.size_rank""",
    "tiers": """select count(*) as moved from (select metro_id from marts.dim_metro group by 1 having count(*) > 1)""",
}
SINGLE = {"facts", "revision", "tiers"}


def collect() -> dict:
    with duckdb.connect(str(config.DB), read_only=True) as db:
        found = {name: db.sql(sql).pl() for name, sql in QUERIES.items()}
    test = pl.read_csv(config.ROOT / "reports" / "signal_test.csv", try_parse_dates=True)
    scores = ["same_as_last_year", "price_trend", "price_trend_and_inventory"]
    by_year = test.group_by(pl.col("month").dt.year().alias("year")).agg(pl.col(scores).mean()).sort("year")
    out = {k: (v.row(0, named=True) if k in SINGLE else v.to_dicts()) for k, v in found.items()}
    out["test"] = {"months": len(test), "all": test.select(pl.col(scores).mean()).row(0, named=True), "years": by_year.to_dicts()}
    if out["revision"]["metros"] == 0:  # only one release loaded so far, so there is nothing to compare
        out["revision"] = None
    for name in ("revision_bins", "inventory"):
        found[name].write_csv(config.ROOT / "reports" / f"{name}.csv", float_precision=3)
    return out


def tidy(value):
    if isinstance(value, float):
        return round(value, 4)
    if isinstance(value, dict):
        return {k: tidy(v) for k, v in value.items()}
    return [tidy(v) for v in value] if isinstance(value, list) else value


def run():
    page = (config.PROJECT / "web" / "page.html").read_text()
    data = json.dumps(tidy(collect()), separators=(",", ":"), allow_nan=False).replace("</", "<\\/")
    out = config.ROOT / "docs" / "index.html"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(page.replace("__DATA__", data))
    return out


if __name__ == "__main__":
    print("page written to", run())
