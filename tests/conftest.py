"""Small made-up data: 45 metros, two releases, one known fixed factor per metro, one gap. No Zillow data is used here."""
import csv
import datetime as dt
import os
import subprocess
import sys

import pytest

METROS, FIRST, MONTHS = 45, dt.date(2016, 1, 1), 96
GAP = (3, 40)  # metro 3 has no price in month 40


def month(i):
    y, m = divmod(FIRST.month - 1 + i, 12)
    return dt.date(FIRST.year + y, m + 1, 1)


def month_end(i):
    return month(i + 1) - dt.timedelta(days=1)


def price(m, i):
    return (100_000 + 9_000 * m) * (1 + 0.001 * (1 + m % 5)) ** i


def factor(m):
    return 0.95 + 0.01 * (m % 9)  # what the newer release multiplies all of history by


def write_metro_file(path, months, value, country=300_000):
    path.parent.mkdir(parents=True, exist_ok=True)
    with open(path, "w", newline="") as f:
        out = csv.writer(f)
        out.writerow(["RegionID", "SizeRank", "RegionName", "RegionType", "StateName"] + [month_end(i) for i in range(months)])
        out.writerow([999, 0, "United States", "country", ""] + [country] * months)
        for m in range(METROS):
            out.writerow([m + 1, m + 1, f"Metro {m}, MA", "msa", "MA"] + [value(m, i) for i in range(months)])


@pytest.fixture(scope="session")
def home(tmp_path_factory):
    root = tmp_path_factory.mktemp("housing")
    source = root / "source"
    hole = lambda m, i, v: "" if (m, i) == GAP else v
    write_metro_file(root / "data/archive/2022-12/home_values.csv", MONTHS - 12, lambda m, i: hole(m, i, price(m, i)))
    write_metro_file(source / "home_values.csv", MONTHS, lambda m, i: hole(m, i, price(m, i) * factor(m)))
    write_metro_file(source / "inventory.csv", MONTHS, lambda m, i: 500 + 10 * m + (i * (m % 7)), country=9_000)
    write_metro_file(source / "days_pending.csv", MONTHS, lambda m, i: 20 + m % 30, country=30)
    for name in ("fed_funds", "mortgage_30y", "cpi", "unemployment", "permits"):
        with open(source / f"{name}.csv", "w") as f:
            f.write("observation_date,X\n")
            for i in range(MONTHS):
                missing = name == "cpi" and i == 60
                f.write(f"{month(i)},{'' if missing else 100 + i}\n")
                if name == "mortgage_30y":
                    f.write(f"{month(i) + dt.timedelta(days=14)},{102 + i}\n")
    os.environ.update(HOUSING_ROOT=str(root), HOUSING_SOURCE=str(source), HOUSING_DB=str(root / "data/warehouse.duckdb"))
    return root


@pytest.fixture(scope="session")
def built(home):
    """The whole pipeline, run on the made-up data."""
    from housing import config, lake, land, signal, site

    first = (land.run(), lake.run())
    dbt = os.path.join(os.path.dirname(sys.executable), "dbt")
    env = {**os.environ, "PYTHONPATH": str(config.PROJECT / "src")}
    args = [dbt, "build", "--profiles-dir", ".", "--target-path", str(home / "target"), "--log-path", str(home / "logs")]
    done = subprocess.run(args, cwd=config.DBT, env=env, capture_output=True, text=True, check=False)
    assert done.returncode == 0, done.stdout[-4000:]
    signal.run(min_rows=200)
    site.run()
    return {"root": home, "landed": first[0], "lake": first[1]}
