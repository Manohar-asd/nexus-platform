import os

from sqlalchemy.engine.url import make_url

from packages.nexus_core.config import Settings, get_settings

_test_database_url = Settings().resolved_test_database_url
_test_database_name = make_url(_test_database_url).database
if (
    _test_database_name is None
    or _test_database_name == "nexus"
    or _test_database_name == "nexus_mutation_test"
    or not _test_database_name.endswith("_test")
):
    raise RuntimeError(
        "TEST_DATABASE_URL must target a database ending in '_test' and must not "
        "target nexus or nexus_mutation_test."
    )

os.environ["TEST_DATABASE_URL"] = _test_database_url
os.environ["DATABASE_URL"] = _test_database_url
get_settings.cache_clear()
