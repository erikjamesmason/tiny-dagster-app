# Testing Guide for Dagster ETL Pipeline

This guide explains the testing strategy for this Dagster application and teaches you about Test-Driven Development (TDD) principles and data validation testing.

## Table of Contents

1. [Getting Started](#getting-started)
2. [Understanding TDD](#understanding-tdd)
3. [Test Structure](#test-structure)
4. [Running Tests](#running-tests)
5. [Test Categories](#test-categories)
6. [What to Test](#what-to-test)
7. [TDD Workflow](#tdd-workflow)
8. [Best Practices](#best-practices)

---

## Getting Started

### Install Dependencies

```bash
# Install the package with dev dependencies
pip install -e ".[dev]"

# Or with uv (if using uv package manager)
uv pip install -e ".[dev]"
```

### Run All Tests

```bash
# Run all tests with coverage report
pytest

# Run with verbose output
pytest -v

# Run specific test file
pytest tests/test_assets.py

# Run specific test class
pytest tests/test_resources.py::TestDuckDBResource

# Run specific test
pytest tests/test_assets.py::TestExtractDataAsset::test_successful_data_extraction
```

---

## Understanding TDD

### What is Test-Driven Development?

TDD is a software development approach where you:

1. **Write the test FIRST** (before implementation)
2. **Run the test** (it should fail - "Red")
3. **Write the minimum code** to make it pass ("Green")
4. **Refactor** the code while keeping tests passing
5. **Repeat** for each new feature

### Benefits of TDD

- **Better Design**: Writing tests first forces you to think about interfaces and requirements
- **Documentation**: Tests serve as living documentation of how code should behave
- **Confidence**: Tests catch regressions when you make changes
- **Less Debugging**: Issues are caught early when they're easier to fix
- **Better Coverage**: You naturally achieve high test coverage

### The AAA Pattern

Most tests follow the **Arrange-Act-Assert** pattern:

```python
def test_example():
    # Arrange: Set up test data and preconditions
    resource = DuckDBResource(database_path="/tmp/test.db")

    # Act: Execute the code being tested
    connection = resource.get_connection()

    # Assert: Verify the results
    assert connection is not None
```

---

## Test Structure

```
tests/
├── __init__.py                    # Makes tests a package
├── conftest.py                    # Shared fixtures and configuration
├── test_resources.py              # Unit tests for resources
├── test_assets.py                 # Unit tests for assets
├── test_data_validation.py        # Data quality validation tests
├── test_integration.py            # End-to-end integration tests
└── README.md                      # This file
```

### Key Files

**conftest.py**: Contains pytest fixtures (reusable test components)
- `temp_db_path`: Temporary database for testing
- `sample_users_data`: Mock user data
- `sample_posts_data`: Mock post data
- `dagster_context`: Mock Dagster execution context

**test_resources.py**: Tests database resources in isolation
- DuckDB connection creation
- Azure SQL connection string building
- Directory creation and file handling

**test_assets.py**: Tests ETL assets individually
- API extraction with mocked HTTP responses
- Data transformation logic
- Data loading to destination

**test_data_validation.py**: Tests data quality rules
- Schema validation
- Business rule compliance
- Data type verification
- Range and consistency checks

**test_integration.py**: Tests the complete pipeline
- End-to-end flow from extract to load
- Integration between components
- Real-world scenarios

---

## Running Tests

### Basic Commands

```bash
# Run all tests
pytest

# Run with coverage report
pytest --cov=dagster_app --cov-report=html

# View coverage report
open htmlcov/index.html  # On macOS
xdg-open htmlcov/index.html  # On Linux
```

### Useful Options

```bash
# Stop at first failure
pytest -x

# Show print statements
pytest -s

# Run tests matching pattern
pytest -k "test_extract"

# Run tests in parallel (install pytest-xdist first)
pytest -n auto

# Show slowest tests
pytest --durations=10
```

### Watch Mode

For TDD workflow, you can use `pytest-watch`:

```bash
pip install pytest-watch
ptw  # Runs tests automatically when files change
```

---

## Test Categories

### 1. Unit Tests

**Purpose**: Test individual components in isolation

**Characteristics**:
- Fast (milliseconds)
- No external dependencies (mocked)
- Test one thing at a time
- High coverage of edge cases

**Examples**:
```python
# Test a single function with mocked dependencies
def test_connection_creation(temp_db_path):
    resource = DuckDBResource(database_path=temp_db_path)
    connection = resource.get_connection()
    assert connection is not None
```

**When to use**: Test every function, class, and method

### 2. Integration Tests

**Purpose**: Test how components work together

**Characteristics**:
- Slower (seconds)
- Use real components where possible
- Mock external services (APIs, cloud databases)
- Test realistic workflows

**Examples**:
```python
# Test the full pipeline
def test_complete_pipeline_execution(...):
    extracted = extract_data(context)
    transformed = transform_data(context, duckdb, extracted)
    load_data(context, duckdb, azure_sql, transformed)
```

**When to use**: Test critical user workflows and data flows

### 3. Data Validation Tests

**Purpose**: Ensure data quality throughout the pipeline

**Characteristics**:
- Verify schema and structure
- Check business rules
- Validate data types and ranges
- Ensure referential integrity

**Examples**:
```python
# Validate data quality rules
def test_post_count_is_always_greater_than_5(...):
    # Verify business rule is enforced
    assert all(df["post_count"] > 5)
```

**When to use**: After every data transformation step

---

## What to Test

### ✅ DO Test

1. **Business Logic**
   - Calculations and transformations
   - Filtering and aggregation rules
   - Data validation rules

2. **Edge Cases**
   - Empty data sets
   - Null values
   - Special characters
   - Boundary conditions (exactly 5 posts vs more than 5)

3. **Error Handling**
   - API failures (404, 500, timeout)
   - Invalid data formats
   - Missing required fields
   - Database connection errors

4. **Data Integrity**
   - Referential integrity (foreign keys)
   - Uniqueness constraints
   - Data type correctness
   - No data loss during transformations

5. **Configuration**
   - Default values work correctly
   - Custom configurations are respected
   - Environment variables are used properly

### ❌ DON'T Test

1. **Framework Code**: Don't test Dagster itself, pandas, DuckDB internals
2. **Trivial Code**: Simple getters/setters with no logic
3. **External Services**: Don't make real API calls or database connections
4. **Implementation Details**: Test behavior, not how it's implemented

---

## TDD Workflow

### Example: Adding a New Feature

Let's say you want to add a feature that filters posts by minimum length.

#### Step 1: Write the Test First

```python
def test_filter_posts_by_minimum_length():
    """Posts shorter than minimum length should be excluded."""
    # Arrange
    posts = [
        {"id": 1, "body": "Short"},
        {"id": 2, "body": "This is a much longer post body"}
    ]

    # Act
    filtered = filter_posts_by_length(posts, min_length=20)

    # Assert
    assert len(filtered) == 1
    assert filtered[0]["id"] == 2
```

#### Step 2: Run the Test (It Fails)

```bash
$ pytest tests/test_assets.py::test_filter_posts_by_minimum_length
# ERROR: function filter_posts_by_length not found
```

#### Step 3: Write Minimal Implementation

```python
def filter_posts_by_length(posts, min_length):
    return [p for p in posts if len(p.get("body", "")) >= min_length]
```

#### Step 4: Run the Test Again (It Passes)

```bash
$ pytest tests/test_assets.py::test_filter_posts_by_minimum_length
# PASSED ✓
```

#### Step 5: Add More Tests for Edge Cases

```python
def test_filter_posts_handles_empty_list():
    assert filter_posts_by_length([], 10) == []

def test_filter_posts_handles_missing_body():
    posts = [{"id": 1}]
    assert filter_posts_by_length(posts, 10) == []
```

#### Step 6: Refactor with Confidence

Now you can refactor the implementation knowing tests will catch any breaking changes.

---

## Best Practices

### 1. Test Names Should Be Descriptive

```python
# ❌ Bad
def test_user():
    ...

# ✅ Good
def test_user_with_more_than_5_posts_is_included_in_summary():
    ...
```

### 2. One Assertion Per Test (Ideally)

```python
# ❌ Bad - hard to know which assertion failed
def test_user_data():
    assert user.name == "Alice"
    assert user.email == "alice@test.com"
    assert user.post_count > 5

# ✅ Good - clear what's being tested
def test_user_name_is_correct():
    assert user.name == "Alice"

def test_user_email_is_valid():
    assert user.email == "alice@test.com"
```

### 3. Use Fixtures for Reusable Test Data

```python
# ✅ Define once in conftest.py, use everywhere
@pytest.fixture
def sample_user():
    return {"id": 1, "name": "Alice", "email": "alice@test.com"}

def test_user_name(sample_user):
    assert sample_user["name"] == "Alice"
```

### 4. Mock External Dependencies

```python
# ✅ Mock API calls - don't make real HTTP requests
@responses.activate
def test_extract_data():
    responses.add(
        responses.GET,
        "https://api.example.com/data",
        json={"data": "test"},
        status=200
    )
    result = extract_data()
    assert result is not None
```

### 5. Test Both Success and Failure Cases

```python
def test_successful_api_call():
    # Test happy path
    ...

def test_api_call_with_404_error():
    # Test error handling
    with pytest.raises(HTTPError):
        ...
```

### 6. Keep Tests Fast

- Use in-memory databases (SQLite, DuckDB)
- Mock slow operations
- Run unit tests frequently, integration tests less often
- Use pytest markers to categorize tests:

```python
@pytest.mark.slow
def test_large_dataset_processing():
    ...

# Run only fast tests: pytest -m "not slow"
```

### 7. Write Tests for Bugs You Find

When you find a bug:

1. Write a test that reproduces the bug (it will fail)
2. Fix the bug
3. Verify the test now passes
4. The test prevents regression

---

## Data Validation Testing

### Why Data Validation Matters

In ETL pipelines, **bad data is worse than no data**. Data validation tests ensure:

- **Correctness**: Data matches expected format and values
- **Completeness**: No missing required fields
- **Consistency**: Relationships between data are logical
- **Accuracy**: Calculations and transformations are correct

### Common Data Validation Tests

#### 1. Schema Validation

```python
def test_user_has_required_fields():
    required = ["id", "name", "email", "company"]
    for field in required:
        assert field in user_data
```

#### 2. Type Validation

```python
def test_user_id_is_integer():
    assert isinstance(user["id"], int)
    # Or with pandas:
    assert pd.api.types.is_integer_dtype(df["user_id"])
```

#### 3. Range Validation

```python
def test_post_count_is_positive():
    assert user["post_count"] > 0
    assert user["post_count"] < 1000000  # Sanity check
```

#### 4. Referential Integrity

```python
def test_posts_reference_existing_users():
    user_ids = {u["id"] for u in users}
    for post in posts:
        assert post["userId"] in user_ids
```

#### 5. Business Rules

```python
def test_only_users_with_more_than_5_posts():
    for user in summary:
        assert user["post_count"] > 5
```

#### 6. Uniqueness

```python
def test_no_duplicate_user_ids():
    ids = [u["id"] for u in users]
    assert len(ids) == len(set(ids))
```

---

## Continuous Integration

Add tests to your CI/CD pipeline:

```yaml
# .github/workflows/test.yml
name: Tests

on: [push, pull_request]

jobs:
  test:
    runs-on: ubuntu-latest
    steps:
      - uses: actions/checkout@v3
      - uses: actions/setup-python@v4
        with:
          python-version: '3.11'
      - name: Install dependencies
        run: |
          pip install -e ".[dev]"
      - name: Run tests
        run: |
          pytest --cov=dagster_app --cov-report=xml
      - name: Upload coverage
        uses: codecov/codecov-action@v3
```

---

## Learning Resources

### Books
- "Test Driven Development: By Example" by Kent Beck
- "Growing Object-Oriented Software, Guided by Tests" by Steve Freeman

### Online
- [Pytest Documentation](https://docs.pytest.org/)
- [Real Python - Testing Guide](https://realpython.com/pytest-python-testing/)
- [Martin Fowler - TDD](https://martinfowler.com/bliki/TestDrivenDevelopment.html)

### Practice
- Write tests BEFORE implementing your next feature
- Aim for >80% code coverage (but focus on quality over quantity)
- Review test failures carefully - they're documentation of what broke
- Refactor tests like production code - keep them clean and maintainable

---

## Summary

**Key Takeaways:**

1. ✅ Write tests first (TDD)
2. ✅ Use AAA pattern (Arrange-Act-Assert)
3. ✅ Test one thing per test
4. ✅ Mock external dependencies
5. ✅ Test edge cases and errors
6. ✅ Validate data quality at every step
7. ✅ Keep tests fast and isolated
8. ✅ Run tests frequently
9. ✅ Use tests as documentation
10. ✅ Refactor with confidence

Happy Testing! 🎉
