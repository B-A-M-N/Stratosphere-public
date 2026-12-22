from fastapi.testclient import TestClient
from stratosphere.service import app

client = TestClient(app)

def test_health():
    r = client.get("/v1/health")
    assert r.status_code == 200
    assert r.json()["status"] == "ok"

def test_ready():
    r = client.get("/v1/ready")
    assert r.status_code == 200

def test_list_accounts_empty():
    r = client.get("/v1/accounts")
    assert r.status_code == 200
    assert "accounts" in r.json()
