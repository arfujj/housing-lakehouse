PY := .venv/bin/python
export PYTHONPATH := $(CURDIR)/src
export HOUSING_DB ?= $(CURDIR)/data/warehouse.duckdb
export DAGSTER_HOME := $(CURDIR)/.dagster
export DLT_TELEMETRY := false
export RUNTIME__DLTHUB_TELEMETRY := false
export DO_NOT_TRACK := 1
export PATH := $(CURDIR)/.venv/bin:$(PATH)

setup:
	uv venv -q --python 3.12 .venv && uv pip install -q --python $(PY) -r requirements.txt
land:
	$(PY) -m housing.land
lake:
	$(PY) -m housing.lake
dbt:
	cd dbt && ../.venv/bin/dbt build --profiles-dir .
all: land lake dbt
	$(PY) -m housing.signal
	$(PY) -m housing.site
run: manifest dagster-home       # the same steps through Dagster
	.venv/bin/dagster job execute -m housing.definitions -j refresh_everything
ui: manifest dagster-home
	.venv/bin/dagster dev -m housing.definitions
test: manifest
	$(PY) -m pytest -q
	.venv/bin/ruff check src tests
manifest:                # Dagster reads the dbt graph from this file
	cd dbt && ../.venv/bin/dbt --quiet parse --profiles-dir .
dagster-home:
	@mkdir -p .dagster && printf 'telemetry:\n  enabled: false\n' > .dagster/dagster.yaml
.PHONY: setup land lake dbt all run ui test manifest dagster-home
