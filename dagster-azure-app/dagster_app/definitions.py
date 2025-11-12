"""Dagster definitions - main entry point."""

import os
from dagster import Definitions, EnvVar, load_assets_from_modules
from . import assets
from .resources import DuckDBResource, AzureSQLResource


# Load all assets
all_assets = load_assets_from_modules([assets])

# Define resources
resources = {
    "duckdb_resource": DuckDBResource(
        database_path=os.getenv("DUCKDB_PATH", "data/dagster.duckdb")
    ),
    "azure_sql_resource": AzureSQLResource(
        server=EnvVar("AZURE_SQL_SERVER"),
        database=EnvVar("AZURE_SQL_DATABASE"),
        username=EnvVar("AZURE_SQL_USERNAME"),
        password=EnvVar("AZURE_SQL_PASSWORD"),
    ),
}

# Create Definitions object
defs = Definitions(
    assets=all_assets,
    resources=resources,
)
