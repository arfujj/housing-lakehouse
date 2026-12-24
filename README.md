# Housing Lakehouse

**When Zillow publishes new home prices, do the old ones stay the same?**

No. Zillow's file replaces itself every month, so the change is easy to miss. This project keeps every release in Apache Iceberg and compares them. It covers 894 US metros and 237,711 monthly prices from March 2000 to November 2026, next to rates and inflation from the Federal Reserve.

**[Open the results](https://arfujj.github.io/housing-lakehouse/)**

## What I found

1. **80% of metros had their past prices moved by more than 1%.** That is the release ending August 2025 against the one ending November 2026. New York's value for August 2025 went from $704,429 to $689,203.
2. **The growth rates did not change.** In 893 of 894 metros, one fixed factor was applied to every month. A report that quotes growth still holds. A report that quotes dollars does not.
3. **Prices grew 1.9 points slower the next year where homes for sale jumped.** The median was 4.1% in the fifth of metros with the biggest rise and 6.0% in the fifth with the biggest drop. The gap has the same direction in all seven starting years, 2019 to 2025.
4. **As a forecast, inventory helps only a little.** Adding it cuts the average miss from 6.21 to 5.40 points. Guessing "same as last year" misses by 5.60, and beat the model in 2023 and 2024.

## How it runs

```mermaid
flowchart LR
  A[Zillow and FRED<br/>8 files] --> B[dlt<br/>loads each version once]
  B --> C[Polars<br/>checks the data]
  C --> D[Apache Iceberg<br/>one tag per release]
  D --> E[dbt on DuckDB<br/>14 models, 31 tests]
  E --> F[Forecast test] --> G[Results page]
  H[Dagster<br/>monthly schedule] -.-> B & D & E & G
```

- **[dlt](src/housing/land.py)** remembers the hash of every file, so a rerun with no new data loads nothing. The columns are locked, so a renamed column stops the load.
- **[Polars and Iceberg](src/housing/lake.py)** check each release for duplicates and impossible values before it is committed. Each commit gets a tag such as `v2025_08`, and any older release can be read back exactly as it was.
- **[dbt](dbt/models)** builds three fact tables and two dimensions with enforced column types. [`dim_metro`](dbt/models/marts/dim_metro.sql) is a Type 2 slowly changing dimension that records when a metro moved between price tiers. 457 metros moved at least once.
- **[Dagster](src/housing/definitions.py)** runs it all as 21 linked assets with retries, a monthly schedule, and a final check that the warehouse matches Iceberg.
- **[Tests](tests/test_pipeline.py)** run the whole pipeline on made-up data where the right answer is known in advance.

The data would fit in one pandas script. The point of this setup is keeping history, catching bad files and knowing what changed.

## It started as a class project

I built the [first version](class_version_2025) in December 2025 for a data warehouse course at Boston University, with PostgreSQL, a Type 2 stored procedure and Tableau. I rebuilt it in December 2026.

Rebuilding it turned up a mistake in the first version. About 18% of the prices were blank, mostly months before Zillow covered that metro, and I had filled them with the value from the row above. That row usually belonged to a different city. It made Effingham, IL look like the most volatile market in the country. With blanks left blank, Effingham is number 644 of 894. Two tests now make sure a gap stays a gap and no price crosses between metros.

## Run it

Needs [uv](https://docs.astral.sh/uv/). It runs on a laptop, with no accounts or keys.

```bash
make setup
make run     # everything through Dagster
make ui      # the same thing in a browser
make test
```

Raw Zillow and FRED files are not stored here. The first run downloads the current release. The comparison appears once a second release is loaded. If you saved an older file, put it at `data/archive/<month>/home_values.csv` before the first run.

## Limits

- Two releases show that past prices changed, not why.
- The inventory result is a link, not a cause. Months overlap and nearby metros move together, so there is less evidence than the row count suggests.
- Zillow smooths these values, so sharp turns show up late.
- Metros are ranked against each other to set price tiers, so a metro can move because others did.
- The schedule runs only while Dagster is running. Nothing is hosted.

Home values, homes for sale and days to pending: data provided by Zillow Group. Economic data: FRED, Federal Reserve Bank of St. Louis, with mortgage rates from Freddie Mac. Not endorsed by any of them.
