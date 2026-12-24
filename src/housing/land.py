"""Step 1. dlt lands each public file as parquet, once per version.

dlt remembers the hash of every file it has loaded, so a rerun with no new data loads nothing.
The column contract is frozen, so a renamed or added column stops the load instead of slipping through.
Blank months are dropped here and never filled in later.
"""
import hashlib
import io
from pathlib import Path

import dlt
import polars as pl
from dlt.sources.helpers import requests

from . import config

CONTRACT = {"tables": "evolve", "columns": "freeze", "data_type": "freeze"}
IDS = ["RegionID", "SizeRank", "RegionName", "RegionType", "StateName"]


def fetch(name: str, url: str) -> bytes:
    if config.SOURCE:
        return (Path(config.SOURCE) / f"{name}.csv").read_bytes()
    reply = requests.get(url, timeout=90)
    reply.raise_for_status()
    return reply.content


def tidy_metro(raw: bytes, series: str) -> pl.DataFrame:
    """One column per month becomes one row per metro and month."""
    wide = pl.read_csv(io.BytesIO(raw), infer_schema_length=None)
    missing = set(IDS) - set(wide.columns)
    if missing:
        raise ValueError(f"{series}: the file no longer has {sorted(missing)}")
    tall = (
        wide.unpivot(index=IDS, variable_name="month", value_name="value")
        .with_columns(pl.col("month").str.to_date("%Y-%m-%d").dt.month_start(), pl.col("value").cast(pl.Float64))
        .drop_nulls("value")
    )
    return tall.select(
        pl.lit(series).alias("series"),
        pl.lit(tall["month"].max().strftime("%Y_%m")).alias("version"),
        pl.col("RegionID").cast(pl.Int64).alias("metro_id"),
        pl.col("RegionName").alias("metro"),
        pl.col("StateName").alias("state"),
        pl.col("RegionType").alias("region_type"),
        pl.col("SizeRank").cast(pl.Int64).alias("size_rank"),
        "month",
        "value",
    )


def tidy_fred(raw: bytes, series: str) -> pl.DataFrame:
    """Weekly series become monthly averages. Everything is keyed on the first of the month."""
    data = pl.read_csv(io.BytesIO(raw), infer_schema_length=None, null_values=[".", ""])
    data.columns = ["day", "value"]
    tall = (
        data.with_columns(pl.col("day").str.to_date("%Y-%m-%d"), pl.col("value").cast(pl.Float64))
        .drop_nulls("value")
        .group_by(pl.col("day").dt.month_start().alias("month"))
        .agg(pl.col("value").mean())
        .sort("month")
    )
    version = tall["month"].max().strftime("%Y_%m")
    return tall.select(pl.lit(series).alias("series"), pl.lit(version).alias("version"), "month", "value")


def new_only(raw: bytes, key: str) -> bool:
    seen = dlt.current.resource_state().setdefault("loaded", {}).setdefault(key, [])
    digest = hashlib.sha256(raw).hexdigest()
    if digest in seen:
        return False
    seen.append(digest)
    return True


@dlt.resource(name="metro_series", write_disposition="append", schema_contract=CONTRACT)
def metro_series():
    for old in sorted(config.ARCHIVE.glob("*/*.csv")):  # files saved from earlier months, oldest first
        raw = old.read_bytes()
        if new_only(raw, old.stem):
            yield tidy_metro(raw, old.stem).to_arrow()
    for name, url in config.METRO_FILES.items():
        raw = fetch(name, url)
        if new_only(raw, name):
            yield tidy_metro(raw, name).to_arrow()


@dlt.resource(name="economy_series", write_disposition="append", schema_contract=CONTRACT)
def economy_series():
    for name, code in config.FRED_SERIES.items():
        raw = fetch(name, config.FRED + code)
        if new_only(raw, name):
            yield tidy_fred(raw, name).to_arrow()


def pipeline():
    config.LANDING.mkdir(parents=True, exist_ok=True)
    return dlt.pipeline(
        pipeline_name="housing",
        pipelines_dir=str(config.DATA / "dlt"),
        destination=dlt.destinations.filesystem(bucket_url=config.LANDING.as_uri()),
        dataset_name="zillow_fred",
    )


def run() -> dict:
    pipe = pipeline()
    pipe.run([metro_series(), economy_series()], loader_file_format="parquet")
    counts = pipe.last_trace.last_normalize_info.row_counts if pipe.last_trace.last_normalize_info else {}
    return {k: v for k, v in counts.items() if not k.startswith("_dlt")}


if __name__ == "__main__":
    print("landed", run() or "nothing new")
