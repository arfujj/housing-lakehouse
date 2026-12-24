"""Lets dbt sources read Iceberg tables, including older versions, through the PyIceberg catalog."""
from dbt.adapters.duckdb.plugins import BasePlugin
from dbt.adapters.duckdb.utils import SourceConfig

from . import lake


class Plugin(BasePlugin):
    def load(self, source_config: SourceConfig):
        return lake.read(source_config.get("lake_table", source_config.identifier), source_config.get("version", "current"))
