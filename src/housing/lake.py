"""Step 2. Publish every version of the data to Apache Iceberg.

Each version is checked with Polars first and only then committed. A commit is tagged (v2025_08, v2026_11),
so any earlier version can be read back exactly as it was.
"""
import hashlib

import polars as pl
from pyiceberg.catalog.sql import SqlCatalog
from pyiceberg.exceptions import NoSuchTableError

from . import config

TABLES = ["home_values", "inventory", "days_pending", "economy"]
RANGES = {"home_values": (5_000, 10_000_000), "inventory": (0, 5_000_000), "days_pending": (0, 1_000)}


def catalog() -> SqlCatalog:
    config.LAKE.mkdir(parents=True, exist_ok=True)
    cat = SqlCatalog("lake", uri=f"sqlite:///{config.LAKE / 'catalog.db'}", warehouse=config.LAKE.as_uri())
    cat.create_namespace_if_not_exists("lake")
    return cat


def audit(name: str, data: pl.DataFrame) -> None:
    """Stop before publishing if the version is empty, duplicated or out of range."""
    grain = ["series", "month"] if name == "economy" else ["metro_id", "month"]
    if data.is_empty():
        raise ValueError(f"{name}: no rows")
    if data.select(grain).is_duplicated().any():
        raise ValueError(f"{name}: more than one row for the same {' and '.join(grain)}")
    if name in RANGES:
        low, high = RANGES[name]
        bad = data.filter(~pl.col("value").is_between(low, high))
        if len(bad):
            raise ValueError(f"{name}: {len(bad)} values outside {low} to {high}")


def fingerprint(data: pl.DataFrame) -> str:
    return hashlib.sha256(data.write_csv().encode()).hexdigest()


def publish(cat: SqlCatalog, name: str, version: str, data: pl.DataFrame) -> bool:
    """Commit one version. Returns False when that exact version is already there."""
    audit(name, data)
    mark, tag, arrow = fingerprint(data), f"v{version}", data.to_arrow()
    try:
        table = cat.load_table(f"lake.{name}")
    except NoSuchTableError:
        table = cat.create_table(f"lake.{name}", schema=arrow.schema)
    if table.properties.get(f"housing.{tag}") == mark:
        return False
    table.overwrite(arrow)
    manage = table.manage_snapshots()
    if tag in table.refs():
        manage = manage.remove_tag(tag)
        manage.commit()
        manage = table.manage_snapshots()
    manage.create_tag(table.current_snapshot().snapshot_id, tag).commit()
    with table.transaction() as change:
        change.set_properties({f"housing.{tag}": mark})
    return True


def versions(table) -> list[str]:
    return sorted(ref for ref in table.refs() if ref.startswith("v"))


def read(name: str, version: str = "current"):
    """Arrow table for the current version, the previous one, or a tag such as v2025_08."""
    table = catalog().load_table(f"lake.{name}")
    tags = versions(table)
    if version == "previous":
        if len(tags) < 2:
            return table.scan(limit=0).to_arrow()
        version = tags[-2]
    elif version == "current":
        version = tags[-1]
    return table.scan(snapshot_id=table.snapshot_by_name(version).snapshot_id).to_arrow()


def run() -> dict:
    cat, done = catalog(), {}
    base = config.LANDING / "zillow_fred"
    metro = pl.read_parquet(base / "metro_series" / "*.parquet")
    for (name, version), part in sorted(metro.partition_by("series", "version", as_dict=True).items()):
        data = part.drop("series", "version").unique().sort("metro_id", "month")
        done[f"{name} v{version}"] = (publish(cat, name, version, data), len(data))
    # Each economy series has its own release date, so keep the newest version of each one.
    fred = pl.read_parquet(base / "economy_series" / "*.parquet")
    fred = fred.filter(pl.col("version") == pl.col("version").max().over("series"))
    version = fred["version"].max()
    data = fred.drop("version").unique().sort("series", "month")
    done[f"economy v{version}"] = (publish(cat, "economy", version, data), len(data))
    return done


if __name__ == "__main__":
    for name, (new, rows) in run().items():
        print(f"{name}: {rows:,} rows {'published' if new else 'already there'}")
