import pytest

from lakehouse.common.config import Config, ConfigError


def write(tmp_path, text):
    path = tmp_path / "app.yaml"
    path.write_text(text)
    return path


def test_environment_overrides_default(tmp_path, monkeypatch):
    path = write(tmp_path, "a: {b: '${LAKE_X:-fallback}'}")
    assert Config.load(path).get("a.b") == "fallback"
    monkeypatch.setenv("LAKE_X", "from-env")
    assert Config.load(path).get("a.b") == "from-env"


def test_substituted_numbers_are_typed(tmp_path, monkeypatch):
    monkeypatch.setenv("LAKE_RATE", "2.5")
    assert Config.load(write(tmp_path, "rate: ${LAKE_RATE:-1}")).get("rate") == 2.5


def test_unset_variable_without_default_is_an_error(tmp_path):
    with pytest.raises(ConfigError, match="LAKE_MISSING"):
        Config.load(write(tmp_path, "a: ${LAKE_MISSING}"))


def test_unknown_key_is_an_error():
    with pytest.raises(ConfigError, match=r"batch\.nothing"):
        Config.load().get("batch.nothing")


def test_sources_are_listed_parents_first():
    """Silver checks references in this order, so it must survive loading."""
    assert list(Config.load().get("batch.sources")) == [
        "customers", "products", "orders", "order_items", "payments",
    ]  # fmt: skip
