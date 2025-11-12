"""Dagster resources for database connections."""

import os
import duckdb
import pandas as pd
from sqlalchemy import create_engine
from dagster import ConfigurableResource
from pydantic import Field


class DuckDBResource(ConfigurableResource):
    """DuckDB resource with persistent file storage."""
    
    database_path: str = Field(
        default="data/dagster.duckdb",
        description="Path to DuckDB database file"
    )
    
    def get_connection(self) -> duckdb.DuckDBPyConnection:
        """Get a DuckDB connection."""
        # Ensure directory exists
        os.makedirs(os.path.dirname(self.database_path), exist_ok=True)
        return duckdb.connect(self.database_path)


class AzureSQLResource(ConfigurableResource):
    """Azure SQL Database resource."""
    
    server: str = Field(description="Azure SQL server name (e.g., myserver.database.windows.net)")
    database: str = Field(description="Database name")
    username: str = Field(description="SQL username")
    password: str = Field(description="SQL password")
    driver: str = Field(default="ODBC Driver 18 for SQL Server", description="ODBC driver")
    
    def get_connection_string(self) -> str:
        """Build SQLAlchemy connection string for Azure SQL."""
        # URL encode the password to handle special characters
        from urllib.parse import quote_plus
        
        odbc_str = (
            f"DRIVER={{{self.driver}}};"
            f"SERVER={self.server};"
            f"DATABASE={self.database};"
            f"UID={self.username};"
            f"PWD={self.password};"
            "Encrypt=yes;"
            "TrustServerCertificate=no;"
            "Connection Timeout=30;"
        )
        
        return f"mssql+pyodbc:///?odbc_connect={quote_plus(odbc_str)}"
    
    def get_engine(self):
        """Get SQLAlchemy engine for Azure SQL."""
        return create_engine(self.get_connection_string())
    
    def load_dataframe(self, df: pd.DataFrame, table_name: str, if_exists: str = "replace"):
        """Load a pandas DataFrame to Azure SQL."""
        engine = self.get_engine()
        df.to_sql(table_name, engine, if_exists=if_exists, index=False)
