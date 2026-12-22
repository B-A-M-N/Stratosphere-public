"""Upstream Dots Bridge contract and three-instance delivery qualification suite.

Imports directly from the pinned installed `dots_bridge` package (no hardcoded paths,
no silent module-level skip so missing upstream dependencies fail loudly).
"""

from __future__ import annotations

import asyncio
import json
import time

from cryptography.fernet import Fernet
from dots_bridge.app import create_app
from dots_bridge.bridge import DotsBridge
from dots_bridge.config import Settings
import httpx

from stratosphere.adapters.openai_dots import DotsAdapter
from stratosphere.credentials import CredentialStore
from stratosphere.models import (
    AuthRequest,
    NativeOperationRequest,
    OperationStatus,
    Provider,
    SendRequest,
    VerificationState,
)
from stratosphere.registry import Registry


def test_upstream_dots_http_storage_contract(tmp_path):
    """HTTP/storage contract test against real upstream ASGI app and SQLite store."""

    async def main():
        settings = Settings(
            owner_key="owner-" + "b" * 32,
            api_key="bridge-api-key-12345678901234567890",
            storage_key=Fernet.generate_key().decode(),
            db_path=tmp_path / "bridge.sqlite3",
            public_base_url="http://127.0.0.1:8771",
            port=8771,
        )
        bridge = DotsBridge(settings)
        await bridge.initialize()
        reg = Registry(db_path=tmp_path / "strat.db")
        creds = CredentialStore(store_dir=tmp_path / "sec")
        try:
            await bridge.store.save_subscription(
                {
                    "id": "sub-contract",
                    "owner": settings.owner_user_id,
                    "channel": "default",
                    "destination": {"url": "https://unused.example/hook", "secret": "unused"},
                    "expires_at": time.time() + 3600,
                    "verified_at": time.time(),
                }
            )
            app = create_app(settings, bridge=bridge, start_worker=False)
            asgi_transport = httpx.ASGITransport(app=app)
            ad = DotsAdapter(reg, creds, http_transport_factory=lambda _u: asgi_transport)

            # Enroll WITHOUT raw ChatGPT session token — bridge auth + subscription only
            auth = await ad.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias="contract-dot",
                    credentials={
                        "bridge_url": "http://127.0.0.1:8771",
                        "bridge_api_key": settings.api_key,
                        "consumer_id": "consumer-c",
                        "subscription_id": "sub-contract",
                    },
                )
            )
            assert auth.success is True
            assert auth.verified is True
            assert auth.identity.verification_status == VerificationState.SUBSCRIPTION_VERIFIED.value

            ags = await ad.discover_agents(auth.account_id)
            agent = ags[0].agent_id

            receipt = await ad.send(SendRequest(agent_id=agent, content="hello upstream"))
            assert receipt.accepted is True
            assert receipt.queued is True
            assert receipt.bridge_request_id is not None
            assert receipt.native_message_id is None
            rid = receipt.bridge_request_id

            # Seed reply in upstream store via real reply_to_app
            await bridge.reply_to_app(rid, "upstream reply")

            # Correlated result retrieval via get_result AND invoke_native
            result = await ad.get_result(agent, receipt.local_request_id)
            assert result.status == OperationStatus.RESPONSE_RECEIVED.value
            assert result.bridge_request_id == rid
            assert result.reply == "upstream reply"

            native = await ad.invoke_native(
                NativeOperationRequest(
                    agent_id=agent,
                    operation="get_message",
                    params={"local_request_id": receipt.local_request_id},
                )
            )
            assert native.success is True
            assert native.data["request_id"] == rid
            assert native.data["reply"] == "upstream reply"
            assert native.data["reply_status"] == "replied"
        finally:
            await bridge.close()
            reg.close()

    asyncio.run(main())


def test_upstream_three_dots_delivery_worker_and_recovery(tmp_path):
    """Three independent Dots Bridge instances with real delivery workers,
    controlled synthetic webhook receivers, duplicate/wrong subscription rejection,
    cross-account isolation, idempotency, restart recovery, and independent disconnect.
    """

    async def main():
        specs = [
            ("dot-personal", 8771, "sub-personal", "default"),
            ("dot-business-1", 8772, "sub-biz-1", "default"),
            ("dot-business-2", 8773, "sub-biz-2", "work"),
        ]
        bridges: dict[str, DotsBridge] = {}
        settings_map: dict[str, Settings] = {}
        transports: dict[str, httpx.ASGITransport] = {}
        delivered_by_instance: dict[str, list[dict]] = {name: [] for name, _, _, _ in specs}

        def make_webhook_receiver(inst_name: str, bridge_ref_box: list[DotsBridge]):
            async def webhook_post(url: str, body: bytes, headers: dict[str, str]):
                payload = json.loads(body.decode("utf-8"))
                data = payload.get("data", {})
                delivered_by_instance[inst_name].append(
                    {"url": url, "request_id": data.get("request_id"), "text": data.get("text"), "channel": data.get("channel")}
                )
                # Simulate authentic Dot processing and calling reply_to_app
                req_id = data.get("request_id")
                if req_id and bridge_ref_box:
                    await bridge_ref_box[0].reply_to_app(req_id, f"ACK[{inst_name}]: {data.get('text')}")
                return httpx.Response(200, json={"ok": True})

            return webhook_post

        reg_path = tmp_path / "strat.db"
        sec_path = tmp_path / "sec"
        reg = Registry(db_path=reg_path)
        creds = CredentialStore(store_dir=sec_path)

        try:
            for idx, (name, port, sub_id, channel) in enumerate(specs):
                url = f"http://127.0.0.1:{port}"
                s = Settings(
                    owner_key=f"owner-{idx}-" + "a" * 30,
                    api_key=f"apikey-{idx}-" + "k" * 30,
                    storage_key=Fernet.generate_key().decode(),
                    db_path=tmp_path / f"{name}.sqlite3",
                    public_base_url=url,
                    port=port,
                    worker_interval_seconds=0.05,
                )
                ref_box: list[DotsBridge] = []
                b = DotsBridge(s, webhook_post=make_webhook_receiver(name, ref_box))
                ref_box.append(b)
                await b.initialize()
                await b.store.save_subscription(
                    {
                        "id": sub_id,
                        "owner": s.owner_user_id,
                        "channel": channel,
                        "destination": {"url": f"https://receiver-{name}.invalid/hook", "secret": "whsec_" + "s" * 32},
                        "expires_at": time.time() + 3600,
                        "verified_at": time.time(),
                    }
                )
                await b.start()
                app = create_app(s, bridge=b, start_worker=False)
                bridges[name] = b
                settings_map[name] = s
                transports[url] = httpx.ASGITransport(app=app)

            ad = DotsAdapter(reg, creds, http_transport_factory=lambda u: transports.get(u))

            # 1. Enroll all three accounts
            enrolled: dict[str, tuple[str, str]] = {}
            for name, port, sub_id, channel in specs:
                res = await ad.authenticate(
                    AuthRequest(
                        provider=Provider.OPENAI_DOTS,
                        alias=name,
                        credentials={
                            "bridge_url": f"http://127.0.0.1:{port}",
                            "bridge_api_key": settings_map[name].api_key,
                            "consumer_id": f"consumer-{name}",
                            "subscription_id": sub_id,
                            "channel": channel,
                        },
                    )
                )
                assert res.success is True
                assert res.verified is True
                ags = await ad.discover_agents(res.account_id)
                enrolled[name] = (res.account_id, ags[0].agent_id)

            # 2. Duplicate subscription binding rejected even with different alias & consumer_id
            dup = await ad.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias="dot-personal-clone",
                    credentials={
                        "bridge_url": "http://127.0.0.1:8771",
                        "bridge_api_key": settings_map["dot-personal"].api_key,
                        "consumer_id": "different-consumer",
                        "subscription_id": "sub-personal",
                        "channel": "default",
                    },
                )
            )
            assert dup.success is False
            assert dup.error_code == "duplicate_binding"

            # 3. Wrong subscription ID fails verification and cannot dispatch
            wrong = await ad.authenticate(
                AuthRequest(
                    provider=Provider.OPENAI_DOTS,
                    alias="dot-wrong-sub",
                    credentials={
                        "bridge_url": "http://127.0.0.1:8771",
                        "bridge_api_key": settings_map["dot-personal"].api_key,
                        "consumer_id": "consumer-wrong",
                        "subscription_id": "sub-nonexistent",
                        "channel": "default",
                    },
                )
            )
            assert wrong.success is True
            assert wrong.verified is False
            assert wrong.identity.verification_status == VerificationState.BRIDGE_AUTHENTICATED.value
            wrong_agent = (await ad.discover_agents(wrong.account_id))[0].agent_id
            wrong_send = await ad.send(SendRequest(agent_id=wrong_agent, content="should not dispatch"))
            assert wrong_send.accepted is False
            assert wrong_send.status == OperationStatus.REJECTED_BEFORE_DISPATCH.value
            reg.delete_account(wrong.account_id)

            # 4. Concurrent dispatch to all three Dots with wait=True through real delivery workers
            async def send_one(name: str):
                _, agent_id = enrolled[name]
                return name, await ad.send(
                    SendRequest(
                        agent_id=agent_id,
                        content=f"hello-{name}",
                        correlation_id=f"corr-{name}",
                        idempotency_key=f"idem-{name}-1",
                        wait=True,
                        timeout_s=10,
                    )
                )

            results = dict(await asyncio.gather(*(send_one(name) for name, _, _, _ in specs)))
            for name, _, _, _ in specs:
                r = results[name]
                assert r.accepted is True
                assert r.status == OperationStatus.RESPONSE_RECEIVED.value
                assert r.reply == f"ACK[{name}]: hello-{name}"
                assert len(delivered_by_instance[name]) == 1
                assert delivered_by_instance[name][0]["text"] == f"hello-{name}"

            # 5. Idempotent replay returns same local_request_id without duplicate delivery
            _, personal_agent = enrolled["dot-personal"]
            replay = await ad.send(
                SendRequest(
                    agent_id=personal_agent,
                    content="hello-dot-personal",
                    correlation_id="corr-dot-personal",
                    idempotency_key="idem-dot-personal-1",
                )
            )
            assert replay.local_request_id == results["dot-personal"].local_request_id
            assert len(delivered_by_instance["dot-personal"]) == 1

            # 6. Cross-account operation retrieval denied
            _, biz1_agent = enrolled["dot-business-1"]
            denied = False
            try:
                await ad.get_result(biz1_agent, results["dot-personal"].local_request_id)
            except PermissionError:
                denied = True
            assert denied is True

            # 7. Restart & recovery: close Registry and Bridges, reopen from disk, verify state survives
            for b in bridges.values():
                await b.close()
            reg.close()

            reg = Registry(db_path=reg_path)
            creds = CredentialStore(store_dir=sec_path)
            transports.clear()
            for name, port, _, _ in specs:
                url = f"http://127.0.0.1:{port}"
                s = settings_map[name]
                ref_box = []
                b = DotsBridge(s, webhook_post=make_webhook_receiver(name, ref_box))
                ref_box.append(b)
                await b.initialize()
                await b.start()
                bridges[name] = b
                transports[url] = httpx.ASGITransport(app=create_app(s, bridge=b, start_worker=False))

            ad2 = DotsAdapter(reg, creds, http_transport_factory=lambda u: transports.get(u))
            recovered = await ad2.get_result(personal_agent, results["dot-personal"].local_request_id)
            assert recovered.status == OperationStatus.RESPONSE_RECEIVED.value
            assert recovered.reply == "ACK[dot-personal]: hello-dot-personal"

            # 8. Independent account disconnection: delete dot-business-2, verify others keep working
            biz2_acc, _ = enrolled["dot-business-2"]
            reg.delete_account(biz2_acc)
            assert reg.get_account(biz2_acc) is None
            post_del = await ad2.send(SendRequest(agent_id=biz1_agent, content="still-alive", wait=True, timeout_s=10))
            assert post_del.accepted is True
            assert post_del.reply == "ACK[dot-business-1]: still-alive"
        finally:
            for b in bridges.values():
                await b.close()
            reg.close()

    asyncio.run(main())
