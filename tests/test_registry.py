import pytest
from stratosphere.registry import Registry
from stratosphere.models import Provider, AccountIdentity
from pathlib import Path

def test_registry_account_crud(tmp_path):
    reg = Registry(db_path=tmp_path/"r.db")
    from datetime import datetime, timezone
    acc = AccountIdentity(account_id="a1", provider=Provider.POKE, alias="x", enrolled_at=datetime.now(timezone.utc))
    reg.upsert_account(acc)
    got = reg.get_account("a1")
    assert got is not None
    assert got.provider == Provider.POKE
    assert len(reg.list_accounts()) == 1
    reg.delete_account("a1")
    assert reg.get_account("a1") is None
    reg.close()

def test_registry_agents(tmp_path):
    reg = Registry(db_path=tmp_path/"r.db")
    from stratosphere.models import AgentIdentity, AccountIdentity
    from datetime import datetime, timezone
    reg.upsert_account(AccountIdentity(account_id="a1", provider=Provider.POKE, alias="x", enrolled_at=datetime.now(timezone.utc)))
    ag = AgentIdentity(agent_id="g1", provider=Provider.POKE, account_id="a1", display_name="Poke")
    reg.upsert_agent(ag)
    assert reg.get_agent("g1").display_name == "Poke"
    assert len(reg.list_agents("a1")) == 1
    reg.close()
