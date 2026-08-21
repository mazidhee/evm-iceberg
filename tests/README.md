# JARS Test Suite

This folder contains all the tests for the JARS.

## Running Tests

```bash
# Install test dependencies
pip install pytest pytest-asyncio aiosqlite httpx

# Run all tests
pytest tests/ -v

# If you want coverage
pytest tests/ -v --cov=application --cov-report=html

#If you want to run a specific test file
pytest tests/test_auth.py -v

# Or a specific test class
pytest tests/test_auth.py::TestUserRegistration -v

# Or just a specific test
pytest tests/test_auth.py::TestUserRegistration::test_register_free_user_success -v
```
