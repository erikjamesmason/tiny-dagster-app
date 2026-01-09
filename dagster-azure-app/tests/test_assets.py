"""
Unit tests for Dagster ETL assets.

TDD Concepts Demonstrated:
1. **Mocking External Dependencies**: API calls and databases are mocked
2. **Test Data Fixtures**: Using conftest.py fixtures for reusable test data
3. **Behavior Testing**: Testing what the code DOES, not how it does it
4. **Edge Cases**: Testing boundary conditions and error scenarios

Learning Notes:
- Always mock external services (APIs, databases) in unit tests
- Test both success and failure scenarios
- Use descriptive assertions that explain what's expected
"""

import pytest
import pandas as pd
from unittest.mock import Mock, patch, MagicMock
import responses
from requests.exceptions import HTTPError, Timeout

from dagster_app.assets import extract_data, transform_data, load_data
from dagster_app.resources import DuckDBResource, AzureSQLResource


class TestExtractDataAsset:
    """
    Test suite for the extract_data asset.

    TDD Principle: Test external API interactions with mocks to:
    - Make tests fast (no network calls)
    - Make tests reliable (no dependency on external services)
    - Test error scenarios that are hard to reproduce with real APIs
    """

    @responses.activate
    def test_successful_data_extraction(self, dagster_context, sample_users_data, sample_posts_data):
        """
        Test that extract_data successfully fetches and returns API data.

        TDD Pattern: Happy path testing - verify the basic functionality works.
        """
        # Arrange - Mock the API responses
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=sample_users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=sample_posts_data,
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert
        assert result is not None
        assert "users" in result
        assert "posts" in result
        assert len(result["users"]) == 3
        assert len(result["posts"]) == 8

    @responses.activate
    def test_users_api_returns_404(self, dagster_context):
        """
        Test error handling when users API returns 404.

        Edge Case: What happens when the API endpoint doesn't exist?
        """
        # Arrange - Mock 404 error for users endpoint
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            status=404
        )

        # Act & Assert - Should raise HTTPError
        with pytest.raises(HTTPError):
            extract_data(dagster_context)

    @responses.activate
    def test_posts_api_returns_500(self, dagster_context, sample_users_data):
        """
        Test error handling when posts API returns server error.

        Edge Case: Testing server-side failures.
        """
        # Arrange
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=sample_users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            status=500
        )

        # Act & Assert
        with pytest.raises(HTTPError):
            extract_data(dagster_context)

    @responses.activate
    def test_api_timeout(self, dagster_context):
        """
        Test handling of API timeout.

        Edge Case: Network reliability issues.
        """
        # Arrange - Mock timeout exception
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            body=Timeout("Connection timeout")
        )

        # Act & Assert
        with pytest.raises(Timeout):
            extract_data(dagster_context)

    @responses.activate
    def test_empty_api_response(self, dagster_context):
        """
        Test handling of empty API responses.

        Edge Case: What if the API returns empty arrays?
        """
        # Arrange
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=[],
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=[],
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert - Should still work but return empty lists
        assert result["users"] == []
        assert result["posts"] == []

    @responses.activate
    def test_data_structure_validation(self, dagster_context, sample_users_data, sample_posts_data):
        """
        Test that returned data has the expected structure.

        Data Validation: Verify the contract of what the function returns.
        """
        # Arrange
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=sample_users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=sample_posts_data,
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert - Validate structure
        assert isinstance(result, dict)
        assert isinstance(result["users"], list)
        assert isinstance(result["posts"], list)

        # Validate first user has expected fields
        if result["users"]:
            user = result["users"][0]
            assert "id" in user
            assert "name" in user
            assert "email" in user
            assert "company" in user


class TestTransformDataAsset:
    """
    Test suite for the transform_data asset.

    Learning: Testing data transformations is crucial because:
    - SQL logic can be complex and error-prone
    - Business rules need verification
    - Edge cases can cause unexpected results
    """

    def test_successful_transformation(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that transform_data correctly processes and joins data.

        TDD: Test the expected output given known input data.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        result = transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        assert result == "user_post_summary"

        # Verify the transformed data
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        # User 1 has 6 posts (>5), should be included
        assert len(summary_df) == 1
        assert summary_df.iloc[0]["user_id"] == 1
        assert summary_df.iloc[0]["post_count"] == 6

        conn.close()

    def test_filtering_logic_users_with_more_than_5_posts(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that ONLY users with >5 posts are included.

        Business Logic Testing: Verify the HAVING clause works correctly.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        # All users in summary should have post_count > 5
        assert all(summary_df["post_count"] > 5)

        # User 2 (2 posts) and User 3 (0 posts) should NOT be included
        user_ids = summary_df["user_id"].tolist()
        assert 2 not in user_ids
        assert 3 not in user_ids

        conn.close()

    def test_aggregation_calculations(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that aggregation functions (COUNT, AVG, MAX) are calculated correctly.

        Learning: Verify mathematical calculations in SQL transformations.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        user_1_row = summary_df[summary_df["user_id"] == 1].iloc[0]

        # Verify post count
        assert user_1_row["post_count"] == 6

        # Verify avg_post_length calculation
        # Calculate expected average manually from sample data
        posts_for_user_1 = [p for p in sample_extracted_data["posts"] if p["userId"] == 1]
        expected_avg_length = sum(len(p["body"]) for p in posts_for_user_1) / len(posts_for_user_1)
        assert abs(user_1_row["avg_post_length"] - expected_avg_length) < 0.01

        # Verify max_title_length
        expected_max_title = max(len(p["title"]) for p in posts_for_user_1)
        assert user_1_row["max_title_length"] == expected_max_title

        conn.close()

    def test_company_name_extraction_from_nested_json(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that nested JSON fields (company.name) are correctly extracted.

        Edge Case: JSON field access can fail if structure is unexpected.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        user_1_row = summary_df[summary_df["user_id"] == 1].iloc[0]

        # Verify company name was extracted correctly
        expected_company = sample_extracted_data["users"][0]["company"]["name"]
        assert user_1_row["company_name"] == expected_company

        conn.close()

    def test_empty_input_data(self, dagster_context, temp_db_path):
        """
        Test transformation with empty input data.

        Edge Case: Gracefully handle empty datasets.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        empty_data = {"users": [], "posts": []}

        # Act
        result = transform_data(dagster_context, duckdb_resource, empty_data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        assert result == "user_post_summary"
        assert len(summary_df) == 0  # No results for empty input

        conn.close()

    def test_user_with_no_posts(self, dagster_context, temp_db_path):
        """
        Test that users with 0 posts are excluded (due to >5 filter).

        Edge Case: LEFT JOIN can return users with no posts.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        data = {
            "users": [
                {"id": 1, "name": "User 1", "email": "user1@test.com", "company": {"name": "Company A"}}
            ],
            "posts": []  # No posts for this user
        }

        # Act
        transform_data(dagster_context, duckdb_resource, data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        # User with 0 posts should be filtered out by HAVING clause
        assert len(summary_df) == 0

        conn.close()

    def test_ordering_by_post_count(self, dagster_context, temp_db_path):
        """
        Test that results are ordered by post_count DESC.

        Learning: Test sorting logic to ensure correct ordering.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        data = {
            "users": [
                {"id": 1, "name": "User 1", "email": "u1@test.com", "company": {"name": "C1"}},
                {"id": 2, "name": "User 2", "email": "u2@test.com", "company": {"name": "C2"}},
            ],
            "posts": [
                {"userId": 1, "id": i, "title": f"Post {i}", "body": "Body text"}
                for i in range(1, 7)  # 6 posts for User 1
            ] + [
                {"userId": 2, "id": i, "title": f"Post {i}", "body": "Body text"}
                for i in range(7, 15)  # 8 posts for User 2
            ]
        }

        # Act
        transform_data(dagster_context, duckdb_resource, data)

        # Assert
        conn = duckdb_resource.get_connection()
        summary_df = conn.execute("SELECT * FROM user_post_summary").df()

        # User 2 (8 posts) should be first, User 1 (6 posts) should be second
        assert summary_df.iloc[0]["user_id"] == 2
        assert summary_df.iloc[0]["post_count"] == 8
        assert summary_df.iloc[1]["user_id"] == 1
        assert summary_df.iloc[1]["post_count"] == 6

        conn.close()


class TestLoadDataAsset:
    """
    Test suite for the load_data asset.

    Learning: Testing data loading involves:
    - Verifying data is read correctly from source
    - Ensuring data is written correctly to destination
    - Handling errors and edge cases
    """

    def test_successful_data_load(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that load_data successfully loads data to Azure SQL.

        TDD: Use mocks to test the integration without real Azure SQL.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # First, create transformed data in DuckDB
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Mock Azure SQL resource
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        load_data(
            dagster_context,
            duckdb_resource,
            mock_azure_sql,
            "user_post_summary"
        )

        # Assert - Verify load_dataframe was called
        mock_azure_sql.load_dataframe.assert_called_once()

        # Verify the DataFrame passed to Azure SQL has correct structure
        call_args = mock_azure_sql.load_dataframe.call_args
        df_arg = call_args[0][0]  # First positional argument
        table_name = call_args[0][1]  # Second positional argument
        if_exists = call_args[1]["if_exists"]  # Keyword argument

        assert isinstance(df_arg, pd.DataFrame)
        assert table_name == "user_post_summary"
        assert if_exists == "replace"
        assert len(df_arg) == 1  # Only User 1 has >5 posts

    def test_data_integrity_between_duckdb_and_azure_sql(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that data loaded to Azure SQL matches DuckDB source.

        Data Validation: Ensure no data corruption during transfer.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Get expected data from DuckDB
        conn = duckdb_resource.get_connection()
        expected_df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        # Mock Azure SQL
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        load_data(
            dagster_context,
            duckdb_resource,
            mock_azure_sql,
            "user_post_summary"
        )

        # Assert - Compare DataFrames
        actual_df = mock_azure_sql.load_dataframe.call_args[0][0]
        pd.testing.assert_frame_equal(actual_df, expected_df)

    def test_load_with_empty_result_set(self, dagster_context, temp_db_path):
        """
        Test loading when transformation produces no results.

        Edge Case: Handle empty DataFrames gracefully.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Create empty transformed data
        conn = duckdb_resource.get_connection()
        conn.execute("""
            CREATE TABLE user_post_summary (
                user_id INTEGER,
                user_name VARCHAR,
                email VARCHAR,
                company_name VARCHAR,
                post_count INTEGER,
                avg_post_length DOUBLE,
                max_title_length INTEGER
            )
        """)
        conn.close()

        # Mock Azure SQL
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        load_data(
            dagster_context,
            duckdb_resource,
            mock_azure_sql,
            "user_post_summary"
        )

        # Assert - Should still call load_dataframe with empty DataFrame
        mock_azure_sql.load_dataframe.assert_called_once()
        df_arg = mock_azure_sql.load_dataframe.call_args[0][0]
        assert len(df_arg) == 0

    def test_load_verifies_table_name(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that load_data uses the correct table name.

        Contract Testing: Verify the table name parameter is used correctly.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        load_data(
            dagster_context,
            duckdb_resource,
            mock_azure_sql,
            "user_post_summary"
        )

        # Assert
        table_name = mock_azure_sql.load_dataframe.call_args[0][1]
        assert table_name == "user_post_summary"

    def test_load_uses_replace_mode(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that load_data uses 'replace' mode for if_exists parameter.

        Learning: Test configuration parameters to ensure correct behavior.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        load_data(
            dagster_context,
            duckdb_resource,
            mock_azure_sql,
            "user_post_summary"
        )

        # Assert
        if_exists = mock_azure_sql.load_dataframe.call_args[1]["if_exists"]
        assert if_exists == "replace"
