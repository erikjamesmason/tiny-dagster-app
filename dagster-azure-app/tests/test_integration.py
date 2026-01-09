"""
Integration Tests for Full ETL Pipeline.

TDD Concepts for Integration Testing:
1. **End-to-End Testing**: Test the full flow from extract to load
2. **Real Components**: Use real DuckDB (not mocked) to test integration
3. **Mock External Services**: Still mock APIs and Azure SQL to avoid dependencies
4. **Data Flow Validation**: Verify data flows correctly through all stages

Learning Notes:
Integration tests differ from unit tests:
- Unit tests: Test individual components in isolation
- Integration tests: Test how components work together

Integration tests are slower but catch issues that unit tests miss:
- Interface mismatches between components
- Data format issues across boundaries
- Unexpected interactions between systems

Run unit tests frequently (they're fast), integration tests less often.
"""

import pytest
import responses
from unittest.mock import Mock

from dagster_app.assets import extract_data, transform_data, load_data
from dagster_app.resources import DuckDBResource, AzureSQLResource


class TestFullETLPipeline:
    """
    Test the complete ETL pipeline from extraction to loading.

    Learning: Integration tests verify that all components work together correctly.
    """

    @responses.activate
    def test_complete_pipeline_execution(
        self, dagster_context, temp_db_path, sample_users_data, sample_posts_data
    ):
        """
        Test the full pipeline: extract -> transform -> load.

        This is an end-to-end test that verifies:
        1. Data can be extracted from API
        2. Extracted data can be transformed in DuckDB
        3. Transformed data can be loaded to Azure SQL
        4. Data integrity is maintained throughout
        """
        # Arrange - Mock API responses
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

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act - Execute the full pipeline
        # Step 1: Extract
        extracted_data = extract_data(dagster_context)

        # Step 2: Transform
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)

        # Step 3: Load
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Verify the pipeline executed successfully
        assert extracted_data is not None
        assert table_name == "user_post_summary"
        mock_azure_sql.load_dataframe.assert_called_once()

        # Verify final data quality
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        assert len(loaded_df) == 1  # Only User 1 has >5 posts
        assert loaded_df.iloc[0]["user_id"] == 1
        assert loaded_df.iloc[0]["post_count"] == 6

    @responses.activate
    def test_pipeline_with_multiple_qualifying_users(
        self, dagster_context, temp_db_path
    ):
        """
        Test pipeline with multiple users who have >5 posts.

        Learning: Test realistic scenarios with multiple qualifying records.
        """
        # Arrange - Create test data with 2 users having >5 posts
        users_data = [
            {
                "id": 1,
                "name": "Alice",
                "email": "alice@example.com",
                "company": {"name": "TechCorp"}
            },
            {
                "id": 2,
                "name": "Bob",
                "email": "bob@example.com",
                "company": {"name": "DataCo"}
            }
        ]

        posts_data = (
            [{"userId": 1, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
             for i in range(1, 8)]  # 7 posts for Alice
            +
            [{"userId": 2, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
             for i in range(8, 15)]  # 7 posts for Bob
        )

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        assert len(loaded_df) == 2  # Both users have >5 posts
        assert set(loaded_df["user_id"]) == {1, 2}

    @responses.activate
    def test_pipeline_filters_out_users_with_few_posts(
        self, dagster_context, temp_db_path
    ):
        """
        Test that pipeline correctly filters out users with <=5 posts.

        Business Logic Test: Verify the filtering requirement works end-to-end.
        """
        # Arrange - Users with varying post counts
        users_data = [
            {
                "id": 1,
                "name": "Alice",
                "email": "alice@example.com",
                "company": {"name": "TechCorp"}
            },
            {
                "id": 2,
                "name": "Bob",
                "email": "bob@example.com",
                "company": {"name": "DataCo"}
            },
            {
                "id": 3,
                "name": "Charlie",
                "email": "charlie@example.com",
                "company": {"name": "CloudInc"}
            }
        ]

        posts_data = (
            [{"userId": 1, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
             for i in range(1, 9)]  # 8 posts - QUALIFIES
            +
            [{"userId": 2, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
             for i in range(9, 14)]  # 5 posts - DOES NOT QUALIFY
            +
            [{"userId": 3, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
             for i in range(14, 16)]  # 2 posts - DOES NOT QUALIFY
        )

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Only Alice (8 posts) should be in final result
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        assert len(loaded_df) == 1
        assert loaded_df.iloc[0]["user_id"] == 1
        assert loaded_df.iloc[0]["user_name"] == "Alice"

    @responses.activate
    def test_pipeline_calculates_correct_aggregations(
        self, dagster_context, temp_db_path
    ):
        """
        Test that aggregations (COUNT, AVG, MAX) are calculated correctly end-to-end.

        Data Quality Test: Verify calculations with known input/output.
        """
        # Arrange - Create data with predictable aggregations
        users_data = [
            {
                "id": 1,
                "name": "Alice",
                "email": "alice@example.com",
                "company": {"name": "TechCorp"}
            }
        ]

        # Create 6 posts with specific lengths
        posts_data = [
            {"userId": 1, "id": 1, "title": "12345", "body": "1234567890"},  # title=5, body=10
            {"userId": 1, "id": 2, "title": "123456", "body": "12345678901234567890"},  # title=6, body=20
            {"userId": 1, "id": 3, "title": "1234567", "body": "123456789012345"},  # title=7, body=15
            {"userId": 1, "id": 4, "title": "12", "body": "12345"},  # title=2, body=5
            {"userId": 1, "id": 5, "title": "123", "body": "1234567890123456789012345"},  # title=3, body=25
            {"userId": 1, "id": 6, "title": "1234", "body": "123456789012345678901234567890"},  # title=4, body=30
        ]

        # Expected aggregations:
        # COUNT: 6
        # AVG body length: (10+20+15+5+25+30)/6 = 105/6 = 17.5
        # MAX title length: 7

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Verify aggregations
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        row = loaded_df.iloc[0]

        assert row["post_count"] == 6
        assert abs(row["avg_post_length"] - 17.5) < 0.01
        assert row["max_title_length"] == 7

    @responses.activate
    def test_pipeline_preserves_user_information(
        self, dagster_context, temp_db_path
    ):
        """
        Test that user information (name, email, company) is preserved through pipeline.

        Data Integrity Test: Ensure no data loss during transformations.
        """
        # Arrange
        users_data = [
            {
                "id": 1,
                "name": "Alice Johnson",
                "email": "alice.johnson@techcorp.com",
                "company": {"name": "TechCorp Industries"}
            }
        ]

        posts_data = [
            {"userId": 1, "id": i, "title": f"Post {i}", "body": f"Body {i}"}
            for i in range(1, 7)
        ]

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Verify user info is preserved
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        row = loaded_df.iloc[0]

        assert row["user_name"] == "Alice Johnson"
        assert row["email"] == "alice.johnson@techcorp.com"
        assert row["company_name"] == "TechCorp Industries"

    @responses.activate
    def test_pipeline_handles_special_characters_in_data(
        self, dagster_context, temp_db_path
    ):
        """
        Test that pipeline handles special characters in strings correctly.

        Edge Case: Ensure SQL injection and encoding issues don't occur.
        """
        # Arrange - Data with special characters
        users_data = [
            {
                "id": 1,
                "name": "O'Brien & Associates",
                "email": "test@example.com",
                "company": {"name": "Smith & Co. \"The Best\""}
            }
        ]

        posts_data = [
            {"userId": 1, "id": i, "title": f"Post '{i}'", "body": f"Body with \"quotes\" & symbols"}
            for i in range(1, 7)
        ]

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act - Should not raise any SQL errors
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Data with special characters is preserved
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        row = loaded_df.iloc[0]

        assert "O'Brien" in row["user_name"]
        assert "Smith & Co." in row["company_name"]

    @responses.activate
    def test_pipeline_with_no_qualifying_users(
        self, dagster_context, temp_db_path
    ):
        """
        Test pipeline when no users meet the >5 posts requirement.

        Edge Case: Verify pipeline handles empty result sets gracefully.
        """
        # Arrange - All users have <=5 posts
        users_data = [
            {"id": 1, "name": "Alice", "email": "alice@test.com", "company": {"name": "Co1"}},
            {"id": 2, "name": "Bob", "email": "bob@test.com", "company": {"name": "Co2"}}
        ]

        posts_data = [
            {"userId": 1, "id": 1, "title": "Post 1", "body": "Body 1"},
            {"userId": 2, "id": 2, "title": "Post 2", "body": "Body 2"}
        ]

        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/users",
            json=users_data,
            status=200
        )
        responses.add(
            responses.GET,
            "https://jsonplaceholder.typicode.com/posts",
            json=posts_data,
            status=200
        )

        duckdb_resource = DuckDBResource(database_path=temp_db_path)
        mock_azure_sql = Mock(spec=AzureSQLResource)

        # Act
        extracted_data = extract_data(dagster_context)
        table_name = transform_data(dagster_context, duckdb_resource, extracted_data)
        load_data(dagster_context, duckdb_resource, mock_azure_sql, table_name)

        # Assert - Empty DataFrame should be loaded
        loaded_df = mock_azure_sql.load_dataframe.call_args[0][0]
        assert len(loaded_df) == 0
