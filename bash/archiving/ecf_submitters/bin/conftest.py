"""
pytest configuration and fixtures

Provides shared fixtures for all tests.
"""

import pytest
from pathlib import Path


@pytest.fixture(scope="session")
def test_data_dir():
    """Get path to test data directory."""
    return Path(__file__).parent / 'fixtures'


@pytest.fixture(scope="session")
def def_fixtures_dir():
    """Get path to .def fixture files."""
    fixtures_dir = Path(__file__).parent / 'fixtures' / 'expected_outputs'
    return fixtures_dir


@pytest.fixture
def sample_parameters():
    """Provide sample parameter sets for testing."""
    return {
        'small': [31, 34, 78, 79],
        'medium': [31, 34, 78, 79, 139, 141, 143, 144],
        'large': list(range(31, 50)) + list(range(100, 150)),
    }


@pytest.fixture
def sample_periods():
    """Provide sample period strings for testing."""
    return {
        'single': '202301',
        'multiple': ['202301', '202302', '202303'],
        'range': '202301:202312',
    }


def pytest_configure(config):
    """Configure pytest with custom markers."""
    config.addinivalue_line(
        "markers", "integration: mark test as integration test"
    )
    config.addinivalue_line(
        "markers", "slow: mark test as slow running"
    )
    config.addinivalue_line(
        "markers", "fixture_comparison: mark test as fixture comparison test"
    )


def pytest_collection_modifyitems(config, items):
    """Add markers to tests based on name patterns."""
    for item in items:
        if "integration" in item.nodeid:
            item.add_marker(pytest.mark.integration)
        if "slow" in item.nodeid:
            item.add_marker(pytest.mark.slow)
        if "fixture" in item.nodeid:
            item.add_marker(pytest.mark.fixture_comparison)
