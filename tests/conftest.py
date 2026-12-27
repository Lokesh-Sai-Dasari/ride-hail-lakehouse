import pytest
from lakehouse.pipeline import spark_session


@pytest.fixture(scope="session")
def spark():
    s = spark_session(cores=2, memory="2g")
    yield s
    s.stop()
