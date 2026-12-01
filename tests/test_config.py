"""Config: credential sourcing and the no-secret-in-history guarantee."""

import warnings

import pytest
from pydantic import ValidationError

from xmemory_temporal import XmemoryConfig


def test_api_key_never_serialized() -> None:
    # The config carries the env var NAME, never the key. Nothing that could
    # leak a secret into Temporal history should appear in a dump.
    cfg = XmemoryConfig(instance_id="inst-1", api_key_env="MY_XMEM_KEY")
    dumped = cfg.model_dump_json()
    assert "MY_XMEM_KEY" in dumped  # the var name is fine
    assert "xmem_" not in dumped
    assert "api_key" not in cfg.model_dump()


def test_resolve_api_key_reads_env(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("XMEM_API_KEY", "xmem_secret")
    cfg = XmemoryConfig(instance_id="inst-1")
    assert cfg.resolve_api_key() == "xmem_secret"


def test_resolve_api_key_custom_var(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("OTHER_KEY", "xmem_other")
    cfg = XmemoryConfig(instance_id="inst-1", api_key_env="OTHER_KEY")
    assert cfg.resolve_api_key() == "xmem_other"


def test_missing_key_raises(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("XMEM_API_KEY", raising=False)
    cfg = XmemoryConfig(instance_id="inst-1")
    with pytest.raises(ValueError, match="XMEM_API_KEY"):
        cfg.resolve_api_key()


def test_frozen() -> None:
    cfg = XmemoryConfig(instance_id="inst-1")
    with pytest.raises(ValidationError, match="frozen"):
        cfg.instance_id = "other"  # type: ignore[misc]


def test_client_timeout_below_every_activity_budget() -> None:
    # The client (httpx) must give up before Temporal for EVERY budget a workflow
    # could choose, not just the comfortable defaults. Budgets at or under the
    # margin get a proportional one, so there is no input that inverts the order.
    from xmemory_temporal import XmemoryTimeouts
    from xmemory_temporal.config import client_timeout_seconds

    t = XmemoryTimeouts()
    defaults = [t.read_seconds, t.write_seconds, t.write_start_seconds, t.write_status_seconds]
    for budget in [*defaults, 0.5, 1, 2, 5, 6, 10, 3600]:
        assert client_timeout_seconds(budget) < budget


def test_default_extraction_logic_is_deprecated_but_accepted() -> None:
    with pytest.warns(DeprecationWarning, match="default_extraction_logic"):
        cfg = XmemoryConfig(instance_id="inst-1", default_extraction_logic="fast")
    assert cfg.instance_id == "inst-1"
    # A config serialized by an earlier release still loads.
    with pytest.warns(DeprecationWarning, match="default_extraction_logic"):
        XmemoryConfig.model_validate_json('{"instance_id": "inst-1", "default_extraction_logic": "deep"}')


def test_unset_extraction_logic_does_not_warn() -> None:
    with warnings.catch_warnings():
        warnings.simplefilter("error")
        XmemoryConfig(instance_id="inst-1")
