"""
Data Validation Tests for ETL Pipeline.

TDD Concepts for Data Quality:
1. **Schema Validation**: Ensure data has expected structure and types
2. **Business Rules**: Verify data meets business requirements
3. **Data Integrity**: Check for nulls, duplicates, referential integrity
4. **Range Checks**: Validate data is within expected ranges
5. **Consistency Checks**: Ensure relationships between fields are logical

Learning Notes:
Data validation testing is CRITICAL in production ETL pipelines because:
- Bad data can corrupt downstream systems
- Data quality issues are expensive to fix after loading
- Prevention is better than debugging production issues
- Automated validation catches issues early

These tests would typically run BEFORE loading data to production.
"""

import pytest
import pandas as pd
import responses
from dagster_app.assets import extract_data, transform_data
from dagster_app.resources import DuckDBResource


class TestExtractedDataValidation:
    """
    Validate data quality immediately after extraction.

    TDD Principle: Validate data at the source to catch issues early.
    """

    @responses.activate
    def test_extracted_users_have_required_fields(self, dagster_context, sample_users_data):
        """
        Test that all extracted users have required fields.

        Data Quality Rule: Each user must have id, name, email, and company.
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
            json=[],
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert - Schema validation
        required_fields = ["id", "name", "email", "company"]
        for user in result["users"]:
            for field in required_fields:
                assert field in user, f"User missing required field: {field}"

    @responses.activate
    def test_extracted_users_have_valid_email_format(self, dagster_context, sample_users_data):
        """
        Test that all user emails contain '@' symbol (basic validation).

        Data Quality Rule: Email addresses should be in valid format.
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
            json=[],
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert - Email format validation
        for user in result["users"]:
            email = user.get("email", "")
            assert "@" in email, f"Invalid email format: {email}"
            assert "." in email, f"Invalid email format: {email}"

    @responses.activate
    def test_extracted_users_have_unique_ids(self, dagster_context, sample_users_data):
        """
        Test that user IDs are unique (no duplicates).

        Data Integrity: Primary keys must be unique.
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
            json=[],
            status=200
        )

        # Act
        result = extract_data(dagster_context)

        # Assert - Uniqueness check
        user_ids = [user["id"] for user in result["users"]]
        assert len(user_ids) == len(set(user_ids)), "Duplicate user IDs found!"

    @responses.activate
    def test_extracted_posts_have_required_fields(
        self, dagster_context, sample_users_data, sample_posts_data
    ):
        """
        Test that all extracted posts have required fields.

        Schema Validation: Each post must have userId, id, title, body.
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

        # Assert
        required_fields = ["userId", "id", "title", "body"]
        for post in result["posts"]:
            for field in required_fields:
                assert field in post, f"Post missing required field: {field}"

    @responses.activate
    def test_extracted_posts_reference_valid_users(
        self, dagster_context, sample_users_data, sample_posts_data
    ):
        """
        Test referential integrity: all posts reference existing users.

        Data Integrity: Foreign keys must reference existing primary keys.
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

        # Assert - Referential integrity
        valid_user_ids = {user["id"] for user in result["users"]}
        for post in result["posts"]:
            user_id = post["userId"]
            assert user_id in valid_user_ids, \
                f"Post references non-existent user ID: {user_id}"

    @responses.activate
    def test_extracted_data_not_empty(
        self, dagster_context, sample_users_data, sample_posts_data
    ):
        """
        Test that extracted data is not empty.

        Business Rule: ETL should fail if source data is empty (could indicate upstream issue).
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

        # Assert
        assert len(result["users"]) > 0, "No users extracted - potential upstream issue"
        assert len(result["posts"]) > 0, "No posts extracted - potential upstream issue"


class TestTransformedDataValidation:
    """
    Validate data quality after transformation.

    TDD Principle: Validate transformed data to ensure business logic is correct.
    """

    def test_transformed_data_has_no_null_user_ids(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that transformed data has no NULL user_id values.

        Data Quality Rule: Primary keys cannot be NULL.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert not df["user_id"].isnull().any(), "NULL user_id found in transformed data"

    def test_transformed_data_has_no_null_names(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that transformed data has no NULL user names.

        Data Quality Rule: User names should not be NULL.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert not df["user_name"].isnull().any(), "NULL user_name found"

    def test_post_count_is_always_greater_than_5(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that all transformed records have post_count > 5.

        Business Rule Validation: Verify HAVING clause filter works.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert all(df["post_count"] > 5), "Found users with post_count <= 5"

    def test_post_count_is_positive(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that post_count is always positive.

        Range Validation: Counts should never be negative.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert all(df["post_count"] > 0), "Found non-positive post_count"

    def test_avg_post_length_is_positive(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that average post length is always positive.

        Range Validation: String lengths should be positive.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert all(df["avg_post_length"] > 0), "Found non-positive avg_post_length"

    def test_max_title_length_is_greater_than_zero(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that max title length is always positive.

        Range Validation: Titles should have non-zero length.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert all(df["max_title_length"] > 0), "Found zero or negative max_title_length"

    def test_avg_post_length_is_reasonable(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that average post length is within reasonable range.

        Sanity Check: Detect outliers or calculation errors.
        Typical blog post body: 50-5000 characters.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        # Average post should be between 1 and 10,000 characters
        assert all(df["avg_post_length"] >= 1), "avg_post_length too small"
        assert all(df["avg_post_length"] <= 10000), "avg_post_length suspiciously large"

    def test_email_format_preserved_after_transformation(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that email format is preserved after transformation.

        Data Integrity: Ensure transformations don't corrupt data.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        for email in df["email"]:
            assert "@" in email, f"Email format corrupted: {email}"

    def test_no_duplicate_users_in_transformed_data(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that each user appears only once in transformed data.

        Data Integrity: GROUP BY should ensure uniqueness.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        user_ids = df["user_id"].tolist()
        assert len(user_ids) == len(set(user_ids)), "Duplicate users found in summary"

    def test_company_name_not_null(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that company_name is not NULL.

        Data Quality: Ensure nested field extraction works.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert not df["company_name"].isnull().any(), "NULL company_name found"


class TestDataTypeValidation:
    """
    Validate that data types are correct after transformation.

    Learning: Type validation prevents errors when loading to strict schema databases.
    """

    def test_user_id_is_integer(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that user_id is integer type.

        Type Validation: Ensure numeric fields are numeric.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert pd.api.types.is_integer_dtype(df["user_id"]), \
            "user_id is not integer type"

    def test_post_count_is_integer(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that post_count is integer type.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert pd.api.types.is_integer_dtype(df["post_count"]), \
            "post_count is not integer type"

    def test_avg_post_length_is_numeric(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that avg_post_length is numeric (float) type.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        assert pd.api.types.is_numeric_dtype(df["avg_post_length"]), \
            "avg_post_length is not numeric type"

    def test_string_fields_are_string_type(
        self, dagster_context, temp_db_path, sample_extracted_data
    ):
        """
        Test that string fields (name, email, company) are string type.
        """
        # Arrange
        duckdb_resource = DuckDBResource(database_path=temp_db_path)

        # Act
        transform_data(dagster_context, duckdb_resource, sample_extracted_data)

        # Assert
        conn = duckdb_resource.get_connection()
        df = conn.execute("SELECT * FROM user_post_summary").df()
        conn.close()

        string_fields = ["user_name", "email", "company_name"]
        for field in string_fields:
            assert pd.api.types.is_string_dtype(df[field]) or \
                   pd.api.types.is_object_dtype(df[field]), \
                   f"{field} is not string type"
