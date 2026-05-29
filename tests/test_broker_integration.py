import pytest
import asyncio
import base64
from pathlib import Path

from aiohttp import web, ClientSession, WSMsgType

from mini_mq.config import BrokerConfig, StorageConfig
from mini_mq.broker import Broker
from mini_mq.protocol.commands import Response, encode_value


@pytest.fixture
def tmp_dir(tmp_path):
    return tmp_path / "data"


@pytest.fixture
def broker_config(tmp_dir):
    return BrokerConfig(
        storage=StorageConfig(
            data_dir=tmp_dir,
            fsync_interval_messages=1,
            fsync_interval_ms=100,
        ),
    )


@pytest.fixture
async def broker(broker_config):
    b = Broker(broker_config)
    await b.start()
    yield b
    await b.stop()


@pytest.fixture
def ws_url(broker_config):
    port = broker_config.network.port
    return f"ws://127.0.0.1:{port}/ws"


async def ws_send_recv(session: ClientSession, url: str, payload: str) -> Response:
    async with session.ws_connect(url) as ws:
        await ws.send_str(payload)
        msg = await ws.receive()
        assert msg.type == WSMsgType.TEXT
        return Response.from_json(msg.data)


class TestBrokerIntegration:
    @pytest.mark.asyncio
    async def test_health_check(self, broker, broker_config):
        port = broker_config.network.port
        async with ClientSession() as session:
            async with session.get(f"http://127.0.0.1:{port}/health") as resp:
                assert resp.status == 200
                data = await resp.json()
                assert data["status"] == "ok"

    @pytest.mark.asyncio
    async def test_create_queue(self, broker, ws_url):
        async with ClientSession() as session:
            resp = await ws_send_recv(
                session, ws_url,
                '{"action": "create_queue", "queue": "test_q", "delivery_semantics": "at_least_once"}',
            )
            assert resp.success is True
            assert resp.data["queue"] == "test_q"

    @pytest.mark.asyncio
    async def test_list_queues(self, broker, ws_url):
        async with ClientSession() as session:
            await ws_send_recv(
                session, ws_url,
                '{"action": "create_queue", "queue": "q1"}',
            )
            resp = await ws_send_recv(
                session, ws_url,
                '{"action": "list_queues"}',
            )
            assert resp.success is True
            assert "q1" in resp.data["queues"]

    @pytest.mark.asyncio
    async def test_produce_and_consume(self, broker, ws_url):
        async with ClientSession() as session:
            await ws_send_recv(
                session, ws_url,
                '{"action": "create_queue", "queue": "pq", "delivery_semantics": "at_least_once"}',
            )

            value_b64 = base64.b64encode(b"hello world").decode()
            resp = await ws_send_recv(
                session, ws_url,
                f'{{"action": "produce", "queue": "pq", "key": "greeting", "value": "{value_b64}"}}',
            )
            assert resp.success is True
            assert resp.data["offset"] == 0

            await ws_send_recv(
                session, ws_url,
                '{"action": "subscribe", "queue": "pq", "group": "g1"}',
            )

            async with session.ws_connect(ws_url) as ws:
                await ws.send_str('{"action": "create_queue", "queue": "pq2"}')
                await ws.receive()

                await ws.send_str('{"action": "subscribe", "queue": "pq", "group": "g1"}')
                await ws.receive()

                await ws.send_str('{"action": "consume", "queue": "pq", "group": "g1", "max_messages": 10}')
                msg = await ws.receive()
                consume_resp = Response.from_json(msg.data)
                assert consume_resp.success is True
                assert len(consume_resp.data["messages"]) == 1
                assert consume_resp.data["messages"][0]["key"] == "greeting"

    @pytest.mark.asyncio
    async def test_produce_to_nonexistent_queue(self, broker, ws_url):
        async with ClientSession() as session:
            resp = await ws_send_recv(
                session, ws_url,
                '{"action": "produce", "queue": "nope", "key": "k", "value": ""}',
            )
            assert resp.success is False
            assert "not found" in resp.error

    @pytest.mark.asyncio
    async def test_delete_queue(self, broker, ws_url):
        async with ClientSession() as session:
            await ws_send_recv(
                session, ws_url,
                '{"action": "create_queue", "queue": "del_q"}',
            )
            resp = await ws_send_recv(
                session, ws_url,
                '{"action": "delete_queue", "queue": "del_q"}',
            )
            assert resp.success is True

    @pytest.mark.asyncio
    async def test_ack_message(self, broker, ws_url):
        async with ClientSession() as session:
            await ws_send_recv(
                session, ws_url,
                '{"action": "create_queue", "queue": "ack_q", "delivery_semantics": "at_least_once"}',
            )
            value_b64 = base64.b64encode(b"data").decode()
            await ws_send_recv(
                session, ws_url,
                f'{{"action": "produce", "queue": "ack_q", "key": "k1", "value": "{value_b64}"}}',
            )

            async with session.ws_connect(ws_url) as ws:
                await ws.send_str('{"action": "subscribe", "queue": "ack_q", "group": "g1"}')
                await ws.receive()

                await ws.send_str('{"action": "consume", "queue": "ack_q", "group": "g1"}')
                msg = await ws.receive()
                consume_resp = Response.from_json(msg.data)
                offset = consume_resp.data["messages"][0]["offset"]

                await ws.send_str(f'{{"action": "ack", "queue": "ack_q", "group": "g1", "offset": {offset}}}')
                ack_msg = await ws.receive()
                ack_resp = Response.from_json(ack_msg.data)
                assert ack_resp.success is True
