"""
Unit tests for Dagster resources (DuckDB and Azure SQL).

TDD Concepts Demonstrated:
1. **Arrange-Act-Assert (AAA)** pattern: Each test follows this structure
2. **Test Isolation**: Each test uses its own database/resources
3. **Edge Cases**: Testing special characters, missing directories, etc.
4. **Mocking**: Using mocks to avoid real database connections in unit tests

Learning Notes:
- Unit tests should be fast and not depend on external services
- Test both happy paths and error conditions
- Use descriptive test names that explain what's being tested
"""

import os
import tempfile
from pathlib import Path
from urllib.parse import unquote_plus

import pytest
from unittest.mock import Mock, patch, MagicMock

from dagster_app.resources import DuckDBResource, AzureSQLResource


class TestDuckDBResource:
    """
    Test suite for DuckDB resource.

    TDD Principle: Test the smallest units of functionality in isolation.
    Each test verifies ONE specific behavior.
    """

    def test_default_database_path(self):
        """
        Test that DuckDB resource uses the default path when not specified.

        AAA Pattern:
        - Arrange: Create resource with no custom path
        - Act: Check the database_path attribute
        - Assert: Verify it matches the default
        """
        # Arrange & Act
        resource = DuckDBResource()

        # Assert
        assert resource.database_path == "data/dagster.duckdb"

    def test_custom_database_path(self, temp_db_path):
        """
        Test that DuckDB resource accepts a custom database path.

        Learning: Configuration testing ensures your code respects user settings.
        """
        # Arrange & Act
        resource = DuckDBResource(database_path=temp_db_path)

        # Assert
        assert resource.database_path == temp_db_path

    def test_connection_creation(self, temp_db_path):
        """
        Test that get_connection() returns a valid DuckDB connection.

        Learning: Test that your functions return the correct type of object.
        """
        # Arrange
        resource = DuckDBResource(database_path=temp_db_path)

        # Act
        connection = resource.get_connection()

        # Assert
        assert connection is not None
        assert hasattr(connection, "execute")  # DuckDB connection has execute method

        # Cleanup
        connection.close()

    def test_directory_creation_if_not_exists(self):
        """
        Test that DuckDB creates parent directories if they don't exist.

        Edge Case Testing: What happens when the directory doesn't exist?
        This is critical for robustness in production.
        """
        # Arrange
        with tempfile.TemporaryDirectory() as tmpdir:
            # Create a path with nested directories that don't exist yet
            db_path = os.path.join(tmpdir, "nested", "dir", "test.duckdb")
            assert not os.path.exists(os.path.dirname(db_path))

            resource = DuckDBResource(database_path=db_path)

            # Act
            connection = resource.get_connection()

            # Assert
            assert os.path.exists(os.path.dirname(db_path))
            assert os.path.exists(db_path)

            # Cleanup
            connection.close()

    def test_connection_is_functional(self, temp_db_path):
        """
        Test that the connection can actually execute SQL queries.

        Integration-style Unit Test: Verify the connection works end-to-end.
        """
        # Arrange
        resource = DuckDBResource(database_path=temp_db_path)
        connection = resource.get_connection()

        # Act - Execute a simple query
        result = connection.execute("SELECT 42 as answer").fetchone()

        # Assert
        assert result[0] == 42

        # Cleanup
        connection.close()

    def test_persistent_storage(self, temp_db_path):
        """
        Test that data persists between connections.

        Learning: This tests a key requirement - DuckDB should persist data to disk.
        """
        # Arrange
        resource = DuckDBResource(database_path=temp_db_path)

        # Act - First connection: Create table and insert data
        conn1 = resource.get_connection()
        conn1.execute("CREATE TABLE test (id INTEGER, name VARCHAR)")
        conn1.execute("INSERT INTO test VALUES (1, 'Alice'), (2, 'Bob')")
        conn1.close()

        # Act - Second connection: Read data
        conn2 = resource.get_connection()
        result = conn2.execute("SELECT COUNT(*) FROM test").fetchone()
        conn2.close()

        # Assert
        assert result[0] == 2


class TestAzureSQLResource:
    """
    Test suite for Azure SQL resource.

    Learning: When testing cloud resources, use mocks to avoid:
    - Real network calls
    - Incurring costs
    - Requiring credentials
    - Slow tests
    """

    def test_connection_string_format(self):
        """
        Test that connection string is properly formatted.

        Learning: Test critical business logic like connection string building
        before trying it in production!
        """
        # Arrange
        resource = AzureSQLResource(
            server="myserver.database.windows.net",
            database="mydb",
            username="admin",
            password="password123"
        )

        # Act
        conn_string = resource.get_connection_string()

        # Assert
        assert conn_string.startswith("mssql+pyodbc:///?odbc_connect=")
        assert "SERVER=myserver.database.windows.net" in unquote_plus(conn_string)
        assert "DATABASE=mydb" in unquote_plus(conn_string)
        assert "UID=admin" in unquote_plus(conn_string)
        assert "PWD=password123" in unquote_plus(conn_string)

    def test_password_url_encoding_with_special_characters(self):
        """
        Test that passwords with special characters are properly URL-encoded.

        Edge Case: This is a COMMON production bug! Passwords often contain
        special characters like @, #, %, &, etc. that break connection strings.
        """
        # Arrange
        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="P@ssw0rd!#$%"  # Password with special characters
        )

        # Act
        conn_string = resource.get_connection_string()

        # Assert - Connection string should be valid and encoded
        assert "mssql+pyodbc:///?odbc_connect=" in conn_string
        # The special characters should be in the encoded ODBC string
        assert "PWD=P@ssw0rd!#$%" in unquote_plus(conn_string)

    def test_default_driver(self):
        """
        Test that the default ODBC driver is set correctly.

        Learning: Test default values to ensure they match production requirements.
        """
        # Arrange & Act
        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass"
        )

        # Assert
        assert resource.driver == "ODBC Driver 18 for SQL Server"
        assert "ODBC Driver 18 for SQL Server" in unquote_plus(
            resource.get_connection_string()
        )

    def test_custom_driver(self):
        """
        Test that a custom ODBC driver can be specified.

        Learning: Test configuration flexibility.
        """
        # Arrange & Act
        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass",
            driver="ODBC Driver 17 for SQL Server"
        )

        # Assert
        assert resource.driver == "ODBC Driver 17 for SQL Server"

    def test_connection_string_includes_security_settings(self):
        """
        Test that connection string includes required security settings.

        Security Testing: Verify that encryption and security settings are present.
        """
        # Arrange
        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass"
        )

        # Act
        conn_string = resource.get_connection_string()
        decoded = unquote_plus(conn_string)

        # Assert - Security settings must be present
        assert "Encrypt=yes" in decoded
        assert "TrustServerCertificate=no" in decoded
        assert "Connection Timeout=30" in decoded

    @patch("dagster_app.resources.create_engine")
    def test_get_engine_creates_sqlalchemy_engine(self, mock_create_engine):
        """
        Test that get_engine() creates a SQLAlchemy engine.

        Mocking: We mock create_engine to avoid actual database connections.
        This makes the test fast and doesn't require real credentials.
        """
        # Arrange
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine

        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass"
        )

        # Act
        engine = resource.get_engine()

        # Assert
        mock_create_engine.assert_called_once()
        assert engine == mock_engine

    @patch("dagster_app.resources.create_engine")
    def test_load_dataframe(self, mock_create_engine):
        """
        Test that load_dataframe() correctly calls pandas to_sql.

        Learning: Test the integration between your code and external libraries.
        """
        # Arrange
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine

        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass"
        )

        # Create a mock DataFrame
        mock_df = Mock()

        # Act
        resource.load_dataframe(mock_df, "test_table", if_exists="replace")

        # Assert
        mock_df.to_sql.assert_called_once_with(
            "test_table",
            mock_engine,
            if_exists="replace",
            index=False
        )

    @patch("dagster_app.resources.create_engine")
    def test_load_dataframe_with_different_if_exists_modes(self, mock_create_engine):
        """
        Test that load_dataframe respects different if_exists modes.

        Learning: Test different configuration options to ensure flexibility.
        """
        # Arrange
        mock_engine = Mock()
        mock_create_engine.return_value = mock_engine
        mock_df = Mock()

        resource = AzureSQLResource(
            server="server.windows.net",
            database="db",
            username="user",
            password="pass"
        )

        # Act & Assert - Test 'append' mode
        resource.load_dataframe(mock_df, "table1", if_exists="append")
        mock_df.to_sql.assert_called_with(
            "table1",
            mock_engine,
            if_exists="append",
            index=False
        )

        # Act & Assert - Test 'fail' mode
        resource.load_dataframe(mock_df, "table2", if_exists="fail")
        mock_df.to_sql.assert_called_with(
            "table2",
            mock_engine,
            if_exists="fail",
            index=False
        )
