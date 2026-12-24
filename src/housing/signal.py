"""Step 4. Does rising inventory help predict price growth over the next 12 months?

Walk forward test: for each month, fit only on months whose 12 month result was already known, then score that month.
"""
import duckdb
import numpy as np
import polars as pl

from . import config

MODELS = {
    "price_trend": ["growth_12m_pct", "growth_3m_annual_pct"],
    "price_trend_and_inventory": ["growth_12m_pct", "growth_3m_annual_pct", "inventory"],
}


def load() -> pl.DataFrame:
    with duckdb.connect(str(config.DB), read_only=True) as db:
        data = db.sql("select * from reports.rpt_signal_input").pl()
    # Log change, so doubling and halving count the same. Capped because tiny metros swing wildly.
    change = (1 + pl.col("inventory_growth_12m_pct") / 100).clip(0.2, 5).log() * 100
    return data.with_columns(change.alias("inventory")).drop_nulls(["growth_3m_annual_pct", "next_12m_pct"])


def known_by(data: pl.DataFrame, month) -> pl.DataFrame:
    """Rows whose 12 month outcome had already happened by this month."""
    return data.filter(pl.col("month_start").dt.offset_by("12mo") <= month)


def walk_forward(data: pl.DataFrame, min_rows: int = 2000) -> pl.DataFrame:
    rows = []
    for month in data["month_start"].unique().sort():
        train, test = known_by(data, month), data.filter(pl.col("month_start") == month)
        if len(train) < min_rows:
            continue
        actual = test["next_12m_pct"].to_numpy()
        row = {"month": month, "metros": len(test), "same_as_last_year": np.abs(test["growth_12m_pct"].to_numpy() - actual).mean()}
        for name, cols in MODELS.items():
            fit, use = (np.column_stack([np.ones(len(d)), d.select(cols).to_numpy()]) for d in (train, test))
            weights = np.linalg.lstsq(fit, train["next_12m_pct"].to_numpy(), rcond=None)[0]
            row[name] = np.abs(use @ weights - actual).mean()
        rows.append(row)
    return pl.DataFrame(rows)


def run(min_rows: int = 2000) -> pl.DataFrame:
    result = walk_forward(load(), min_rows)
    out = config.ROOT / "reports"
    out.mkdir(parents=True, exist_ok=True)
    result.write_csv(out / "signal_test.csv", float_precision=4)
    return result


if __name__ == "__main__":
    print(run().select(pl.exclude("month", "metros").mean()))
