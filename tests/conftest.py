"""Shared fixtures."""
import pytest

from lakebridge.config import load_app_config


@pytest.fixture(scope="session")
def cfg(tmp_path_factory):
    """The real configuration, with the lake redirected to a temporary folder."""
    config = load_app_config()
    config.lake.root = str(tmp_path_factory.mktemp("lake"))
    return config


@pytest.fixture(scope="session")
def spark(cfg):
    from lakebridge.spark_session import get_spark

    session = get_spark(cfg, "lakebridge-tests")
    yield session
    session.stop()
