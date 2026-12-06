import pytest

from data_engineering.common.runtime import configure_process_env


@pytest.fixture(scope="session")
def spark(tmp_path_factory):
    configure_process_env()
    from data_engineering.common.spark_session import build_spark

    warehouse = tmp_path_factory.mktemp("spark-warehouse")
    session = build_spark("smartcommerce-tests", warehouse)
    yield session
    session.stop()
