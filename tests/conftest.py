"""Shared pytest fixtures for local Spark tests."""

from __future__ import annotations

from pathlib import Path

import pytest
from dotenv import load_dotenv

from src.common.spark_session import create_spark_session


PROJECT_ROOT = Path(__file__).resolve().parents[1]


@pytest.fixture(scope="session")
def spark():
    """Provide one local SparkSession for the complete test session."""
    load_dotenv(PROJECT_ROOT / ".env")
    session = create_spark_session()
    session.sparkContext.setLogLevel("ERROR")
    yield session
    session.stop()
