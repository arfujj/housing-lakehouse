"""Dagster runs the whole pipeline as assets and checks each step. `make ui` opens it in a browser."""
import json

import dagster as dg
import duckdb
import polars as pl
from dagster_dbt import DagsterDbtTranslator, DagsterDbtTranslatorSettings, DbtCliResource, DbtProject, dbt_assets

from . import config, lake, land, signal, site

project = DbtProject(project_dir=config.DBT, profiles_dir=config.DBT)
project.prepare_if_dev()
# Both releases of home values come from the same Iceberg table, so they share one asset.
SETTINGS = DagsterDbtTranslatorSettings(enable_duplicate_source_asset_keys=True)
RETRY = dg.RetryPolicy(max_retries=3, delay=30, backoff=dg.Backoff.EXPONENTIAL)


class Names(DagsterDbtTranslator):
    def get_asset_key(self, props):
        if props["resource_type"] == "source":
            return dg.AssetKey(["lake", props["name"].removesuffix("_previous")])
        return dg.AssetKey(["warehouse", props["name"]])

    def get_group_name(self, props):
        return "warehouse"


@dg.asset(group_name="ingest", kinds={"dlt", "parquet"}, retry_policy=RETRY)
def landing_files() -> dg.MaterializeResult:
    """New Zillow and Federal Reserve files, loaded once each."""
    return dg.MaterializeResult(metadata={"rows_landed": json.dumps(land.run())})


@dg.multi_asset(
    specs=[dg.AssetSpec(["lake", t], deps=[landing_files], group_name="lake", kinds={"iceberg", "polars"}) for t in lake.TABLES]
)
def iceberg_tables():
    """Audited, then committed as a tagged Iceberg version."""
    done = lake.run()
    for name in lake.TABLES:
        table = lake.catalog().load_table(f"lake.{name}")
        rows = {k: n for k, (_, n) in done.items() if k.startswith(name)}
        yield dg.MaterializeResult(
            asset_key=["lake", name], metadata={"versions": ", ".join(lake.versions(table)), "rows": json.dumps(rows)}
        )


@dbt_assets(manifest=project.manifest_path, project=project, dagster_dbt_translator=Names(SETTINGS))
def warehouse(context: dg.AssetExecutionContext, dbt: DbtCliResource):
    yield from dbt.cli(["build"], context=context).stream()


@dg.asset(deps=[dg.AssetKey(["warehouse", "rpt_signal_input"])], group_name="analysis", kinds={"python"})
def inventory_signal_test() -> dg.MaterializeResult:
    """Walk forward test of the inventory signal."""
    return dg.MaterializeResult(metadata={"months_scored": len(signal.run())})


@dg.asset(
    deps=[inventory_signal_test] + [dg.AssetKey(["warehouse", m]) for m in ("rpt_revisions", "rpt_inventory_signal", "rpt_volatility", "fct_economy_month")],
    group_name="analysis",
    kinds={"html"},
)
def results_page() -> dg.MaterializeResult:
    return dg.MaterializeResult(metadata={"page": str(site.run())})


@dg.asset_check(asset=dg.AssetKey(["warehouse", "fct_housing_month"]))
def warehouse_matches_iceberg() -> dg.AssetCheckResult:
    """Every metro row in the tagged Iceberg version is in the fact table, with the same total."""
    published = pl.from_arrow(lake.read("home_values")).filter(pl.col("region_type") == "msa")["value"]
    with duckdb.connect(str(config.DB), read_only=True) as db:
        rows, total = db.sql("select count(*), sum(home_value) from marts.fct_housing_month").fetchall()[0]
    same = rows == len(published) and abs(total - published.sum()) < 1
    return dg.AssetCheckResult(passed=same, metadata={"iceberg_rows": len(published), "warehouse_rows": rows})


everything = dg.define_asset_job("refresh_everything", selection=dg.AssetSelection.all())

defs = dg.Definitions(
    assets=[landing_files, iceberg_tables, warehouse, inventory_signal_test, results_page],
    asset_checks=[warehouse_matches_iceberg],
    jobs=[everything],
    schedules=[dg.ScheduleDefinition(job=everything, cron_schedule="0 9 18 * *", execution_timezone="America/New_York")],
    resources={"dbt": DbtCliResource(project_dir=project)},
)
