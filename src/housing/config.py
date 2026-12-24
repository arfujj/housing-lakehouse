"""Paths and sources. HOUSING_ROOT moves all generated data, HOUSING_SOURCE reads files from a folder instead of the web."""
import os
from pathlib import Path

PROJECT = Path(__file__).resolve().parents[2]
ROOT = Path(os.environ.get("HOUSING_ROOT", PROJECT))
DATA = ROOT / "data"
LANDING = DATA / "landing"
ARCHIVE = DATA / "archive"
LAKE = DATA / "lake"
DB = Path(os.environ.get("HOUSING_DB", DATA / "warehouse.duckdb"))
SOURCE = os.environ.get("HOUSING_SOURCE")
DBT = PROJECT / "dbt"

ZILLOW = "https://files.zillowstatic.com/research/public_csvs"
METRO_FILES = {
    "home_values": f"{ZILLOW}/zhvi/Metro_zhvi_uc_sfrcondo_tier_0.33_0.67_sm_sa_month.csv",
    "inventory": f"{ZILLOW}/invt_fs/Metro_invt_fs_uc_sfrcondo_month.csv",
    "days_pending": f"{ZILLOW}/med_doz_pending/Metro_med_doz_pending_uc_sfrcondo_month.csv",
}
FRED = "https://fred.stlouisfed.org/graph/fredgraph.csv?id="
FRED_SERIES = {
    "fed_funds": "FEDFUNDS",
    "mortgage_30y": "MORTGAGE30US",
    "cpi": "CPIAUCSL",
    "unemployment": "UNRATE",
    "permits": "PERMIT",
}
