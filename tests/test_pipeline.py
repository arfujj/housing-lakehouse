import json
import re

import duckdb
import polars as pl
import pytest
from conftest import GAP, METROS, MONTHS, factor, month, price


def ask(built, sql):
    with duckdb.connect(str(built["root"] / "data/warehouse.duckdb"), read_only=True) as db:
        return db.sql(sql).fetchall()


def test_second_run_loads_nothing_new(built):
    from housing import lake, land

    assert sum(built["landed"].values()) > 0
    assert land.run() == {}
    assert not any(new for new, _ in lake.run().values())


def test_older_release_reads_back_exactly(built):
    from housing import lake

    old = pl.from_arrow(lake.read("home_values", "previous")).filter(pl.col("metro_id") == 1).sort("month")
    new = pl.from_arrow(lake.read("home_values")).filter(pl.col("metro_id") == 1).sort("month")
    assert len(old) == MONTHS - 12 and len(new) == MONTHS
    assert old["value"][10] == pytest.approx(price(0, 10))
    assert new["value"][10] == pytest.approx(price(0, 10) * factor(0))


def test_revision_report_finds_the_known_factor(built):
    rows = dict(ask(built, "select metro_id, change_pct from reports.rpt_revisions"))
    assert len(rows) == METROS
    for m in range(METROS):
        assert rows[m + 1] == pytest.approx(100 * (factor(m) - 1), abs=1e-6)
    assert ask(built, "select count(*) from reports.rpt_revisions where not same_factor_every_month") == [(0,)]


def test_gap_stays_empty_and_never_becomes_growth(built):
    m, i = GAP
    assert ask(built, f"select count(*) from marts.fct_housing_month where metro_id = {m + 1} and month_start = '{month(i)}'") == [(0,)]
    after = ask(built, f"select growth_1m_pct from marts.fct_housing_month where metro_id = {m + 1} and month_start = '{month(i + 1)}'")
    year = ask(built, f"select growth_12m_pct from marts.fct_housing_month where metro_id = {m + 1} and month_start = '{month(i + 12)}'")
    assert after == [(None,)] and year == [(None,)]


def test_prices_never_cross_metros(built):
    wrong = [r for r in ask(built, "select metro_id, month_start, home_value from marts.fct_housing_month")
             if r[2] != pytest.approx(price(r[0] - 1, (r[1].year - 2016) * 12 + r[1].month - 1) * factor(r[0] - 1))]
    assert wrong == []


def test_unpublished_inflation_month_stays_empty(built):
    assert ask(built, f"select inflation_12m_pct from marts.fct_economy_month where month_start = '{month(60)}'") == [(None,)]
    assert ask(built, f"select mortgage_rate_30y from marts.fct_economy_month where month_start = '{month(5)}'") == [(106.0,)]


def test_country_row_is_not_a_metro(built):
    assert ask(built, "select count(*) from marts.dim_metro where metro_id = 999") == [(0,)]


def test_model_only_learns_from_known_results(built):
    from housing import signal

    data = signal.load()
    when = max(data["month_start"].unique())
    train = signal.known_by(data, when)
    assert train["month_start"].max() == when.replace(year=when.year - 1)
    scrambled = data.with_columns(
        pl.when(pl.col("month_start").dt.offset_by("12mo") > when).then(1e6).otherwise("next_12m_pct").alias("next_12m_pct"))
    assert signal.known_by(scrambled, when).equals(train)


@pytest.mark.parametrize("change, message", [
    (lambda d: d.clear(), "no rows"),
    (lambda d: pl.concat([d, d.head(1)]), "more than one row"),
    (lambda d: d.with_columns(value=pl.lit(-5.0)), "outside"),
])
def test_bad_release_is_never_published(built, change, message):
    from housing import lake

    good = pl.from_arrow(lake.read("home_values"))
    before = lake.versions(lake.catalog().load_table("lake.home_values"))
    with pytest.raises(ValueError, match=message):
        lake.publish(lake.catalog(), "home_values", "2099_01", change(good))
    assert lake.versions(lake.catalog().load_table("lake.home_values")) == before


def test_renamed_column_stops_the_load(home):
    from housing import land

    raw = (home / "source/home_values.csv").read_bytes().replace(b"RegionID", b"RegionCode", 1)
    with pytest.raises(ValueError, match="RegionID"):
        land.tidy_metro(raw, "home_values")


def test_page_uses_warehouse_numbers(built):
    page = (built["root"] / "docs/index.html").read_text()
    data = json.loads(re.search(r"const D=(.*?);\n", page, re.DOTALL).group(1))
    assert data["facts"]["metros"] == METROS and data["facts"]["records"] == METROS * MONTHS - 1
    assert "__DATA__" not in page


def test_dagster_loads_every_step(built):
    import dagster as dg

    from housing.definitions import defs

    keys = {k.to_user_string() for k in defs.resolve_asset_graph().get_all_asset_keys()}
    assert {"landing_files", "lake/home_values", "warehouse/fct_housing_month", "results_page"} <= keys
    dg.Definitions.validate_loadable(defs)


def test_dagster_check_catches_a_mismatch(built):
    from housing.definitions import warehouse_matches_iceberg

    assert warehouse_matches_iceberg().passed
    path = str(built["root"] / "data/warehouse.duckdb")
    with duckdb.connect(path) as db:
        db.sql("create table spare as select * from marts.fct_housing_month")
        db.sql("delete from marts.fct_housing_month where metro_id = 1")
    try:
        assert not warehouse_matches_iceberg().passed
    finally:
        with duckdb.connect(path) as db:
            db.sql("insert into marts.fct_housing_month select * from spare where metro_id = 1")
            db.sql("drop table spare")
