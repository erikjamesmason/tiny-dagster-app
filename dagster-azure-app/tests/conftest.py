"""
Pytest configuration and fixtures for testing Dagster ETL pipeline.

This file contains reusable fixtures that help with:
- Setting up test databases (DuckDB, mock Azure SQL)
- Providing sample data for testing
- Creating mock resources
- Cleaning up test artifacts

TDD Principle: Fixtures help you write tests BEFORE implementation by defining
the test data and environment you expect your code to work with.
"""

import os
import tempfile
from pathlib import Path
from typing import Dict, List

import pandas as pd
import pytest
from dagster import build_op_context


@pytest.fixture
def temp_db_path():
    """
    Provides a temporary DuckDB file path for testing.

    TDD Concept: Isolation - each test gets its own database to avoid side effects.
    The file is automatically cleaned up after the test completes.
    """
    with tempfile.NamedTemporaryFile(suffix=".duckdb", delete=False) as tmp:
        db_path = tmp.name

    yield db_path

    # Cleanup after test
    if os.path.exists(db_path):
        os.unlink(db_path)


@pytest.fixture
def sample_users_data() -> List[Dict]:
    """
    Sample user data from JSONPlaceholder API.

    TDD Concept: Test Data - define expected data structures before implementation.
    This helps you think about edge cases and data validation requirements.
    """
    return [
        {
            "id": 1,
            "name": "Leanne Graham",
            "username": "Bret",
            "email": "Sincere@april.biz",
            "company": {
                "name": "Romaguera-Crona",
                "catchPhrase": "Multi-layered client-server neural-net"
            }
        },
        {
            "id": 2,
            "name": "Ervin Howell",
            "username": "Antonette",
            "email": "Shanna@melissa.tv",
            "company": {
                "name": "Deckow-Crist",
                "catchPhrase": "Proactive didactic contingency"
            }
        },
        {
            "id": 3,
            "name": "Clementine Bauch",
            "username": "Samantha",
            "email": "Nathan@yesenia.net",
            "company": {
                "name": "Romaguera-Jacobson",
                "catchPhrase": "Face to face bifurcated interface"
            }
        }
    ]


@pytest.fixture
def sample_posts_data() -> List[Dict]:
    """
    Sample posts data from JSONPlaceholder API.

    Note: This includes edge cases like:
    - User with many posts (userId=1 has 6 posts)
    - User with few posts (userId=2 has 2 posts)
    - User with no posts (userId=3 has 0 posts)

    TDD Concept: Edge Cases - think about boundaries and special conditions.
    """
    return [
        {
            "userId": 1,
            "id": 1,
            "title": "First Post",
            "body": "This is the first post body with some content here."
        },
        {
            "userId": 1,
            "id": 2,
            "title": "Second Post",
            "body": "Another post with different content."
        },
        {
            "userId": 1,
            "id": 3,
            "title": "Third Post",
            "body": "Yet another post."
        },
        {
            "userId": 1,
            "id": 4,
            "title": "Fourth Post",
            "body": "More content here."
        },
        {
            "userId": 1,
            "id": 5,
            "title": "Fifth Post",
            "body": "Even more content."
        },
        {
            "userId": 1,
            "id": 6,
            "title": "Sixth Post",
            "body": "Final post for user 1."
        },
        {
            "userId": 2,
            "id": 7,
            "title": "User 2 First Post",
            "body": "Short."
        },
        {
            "userId": 2,
            "id": 8,
            "title": "User 2 Second Post",
            "body": "Also brief."
        }
    ]


@pytest.fixture
def sample_extracted_data(sample_users_data, sample_posts_data) -> Dict:
    """
    Combined extracted data as returned by extract_data asset.

    TDD Concept: Contract Testing - define the expected output format
    of your functions before implementing them.
    """
    return {
        "users": sample_users_data,
        "posts": sample_posts_data
    }


@pytest.fixture
def sample_users_df(sample_users_data) -> pd.DataFrame:
    """
    Sample users as a Pandas DataFrame.

    Useful for testing transformation and loading logic.
    """
    return pd.DataFrame(sample_users_data)


@pytest.fixture
def sample_posts_df(sample_posts_data) -> pd.DataFrame:
    """
    Sample posts as a Pandas DataFrame.
    """
    return pd.DataFrame(sample_posts_data)


@pytest.fixture
def dagster_context():
    """
    Provides a mock Dagster execution context for testing assets.

    This allows us to test Dagster assets in isolation without
    running the full Dagster orchestration engine.
    """
    return build_op_context()


@pytest.fixture
def mock_env_vars(monkeypatch):
    """
    Sets up mock environment variables for Azure SQL configuration.

    TDD Concept: Dependency Injection - make external dependencies
    (like environment variables) easy to mock and test.
    """
    env_vars = {
        "AZURE_SQL_SERVER": "test-server.database.windows.net",
        "AZURE_SQL_DATABASE": "test-database",
        "AZURE_SQL_USERNAME": "test-user",
        "AZURE_SQL_PASSWORD": "test-password-123"
    }

    for key, value in env_vars.items():
        monkeypatch.setenv(key, value)

    return env_vars
