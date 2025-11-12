"""Dagster assets for ETL pipeline."""

import requests
import duckdb
from dagster import asset, AssetExecutionContext
from .resources import DuckDBResource, AzureSQLResource


@asset(group_name="etl_pipeline")
def extract_data(context: AssetExecutionContext) -> dict:
    """Extract data from JSONPlaceholder API."""
    context.log.info("Extracting data from API...")
    
    # Fetch users and posts from JSONPlaceholder API
    users_response = requests.get("https://jsonplaceholder.typicode.com/users")
    posts_response = requests.get("https://jsonplaceholder.typicode.com/posts")
    
    users_response.raise_for_status()
    posts_response.raise_for_status()
    
    users = users_response.json()
    posts = posts_response.json()
    
    context.log.info(f"Extracted {len(users)} users and {len(posts)} posts")
    
    return {
        "users": users,
        "posts": posts
    }


@asset(group_name="etl_pipeline", deps=[extract_data])
def transform_data(
    context: AssetExecutionContext,
    duckdb_resource: DuckDBResource,
    extract_data: dict
) -> str:
    """Transform data using DuckDB and persist to file."""
    context.log.info("Transforming data with DuckDB...")
    
    conn = duckdb_resource.get_connection()
    
    # Convert to pandas DataFrames for easier DuckDB loading
    import pandas as pd
    users_df = pd.DataFrame(extract_data["users"])
    posts_df = pd.DataFrame(extract_data["posts"])
    
    # Create tables from DataFrames
    conn.execute("CREATE OR REPLACE TABLE users AS SELECT * FROM users_df")
    conn.execute("CREATE OR REPLACE TABLE posts AS SELECT * FROM posts_df")
    
    # Perform transformation: join users and posts, calculate post count per user
    query = """
    CREATE OR REPLACE TABLE user_post_summary AS
    SELECT 
        u.id as user_id,
        u.name as user_name,
        u.email,
        u.company.name as company_name,
        COUNT(p.id) as post_count,
        AVG(LENGTH(p.body)) as avg_post_length,
        MAX(LENGTH(p.title)) as max_title_length
    FROM users u
    LEFT JOIN posts p ON u.id = p.userId
    GROUP BY u.id, u.name, u.email, u.company.name
    HAVING COUNT(p.id) > 5  -- Filter: only users with more than 5 posts
    ORDER BY post_count DESC
    """
    
    conn.execute(query)
    
    # Verify results
    result = conn.execute("SELECT COUNT(*) as count FROM user_post_summary").fetchone()
    context.log.info(f"Transformed data: {result[0]} user summaries created")
    
    # Return table name for next asset
    return "user_post_summary"


@asset(group_name="etl_pipeline", deps=[transform_data])
def load_data(
    context: AssetExecutionContext,
    duckdb_resource: DuckDBResource,
    azure_sql_resource: AzureSQLResource,
    transform_data: str
) -> None:
    """Load transformed data from DuckDB to Azure SQL."""
    context.log.info("Loading data to Azure SQL...")
    
    # Get data from DuckDB
    duckdb_conn = duckdb_resource.get_connection()
    df = duckdb_conn.execute(f"SELECT * FROM {transform_data}").df()
    
    context.log.info(f"Retrieved {len(df)} rows from DuckDB")
    
    # Load to Azure SQL
    azure_sql_resource.load_dataframe(df, "user_post_summary", if_exists="replace")
    
    context.log.info(f"Successfully loaded {len(df)} rows to Azure SQL")