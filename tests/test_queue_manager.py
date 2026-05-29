import pytest
from pathlib import Path

from mini_mq.config import BrokerConfig, StorageConfig, DeliverySemantics
from mini_mq.queue.queue_manager import QueueManager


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
async def manager(broker_config):
    mgr = QueueManager(broker_config)
    yield mgr
    await mgr.stop_all()


class TestQueueManager:
    @pytest.mark.asyncio
    async def test_create_queue(self, manager):
        queue = await manager.create_queue("test_q")
        assert queue.name == "test_q"
        assert queue.delivery_semantics == DeliverySemantics.AT_LEAST_ONCE

    @pytest.mark.asyncio
    async def test_create_queue_duplicate_raises(self, manager):
        await manager.create_queue("test_q")
        with pytest.raises(ValueError, match="already exists"):
            await manager.create_queue("test_q")

    @pytest.mark.asyncio
    async def test_create_queue_with_semantics(self, manager):
        queue = await manager.create_queue(
            "q2", delivery_semantics=DeliverySemantics.AT_MOST_ONCE
        )
        assert queue.delivery_semantics == DeliverySemantics.AT_MOST_ONCE

    @pytest.mark.asyncio
    async def test_delete_queue(self, manager):
        await manager.create_queue("test_q")
        await manager.delete_queue("test_q")
        assert manager.get_queue("test_q") is None

    @pytest.mark.asyncio
    async def test_delete_nonexistent_raises(self, manager):
        with pytest.raises(ValueError, match="does not exist"):
            await manager.delete_queue("nope")

    @pytest.mark.asyncio
    async def test_get_queue(self, manager):
        await manager.create_queue("test_q")
        queue = manager.get_queue("test_q")
        assert queue is not None
        assert queue.name == "test_q"

    @pytest.mark.asyncio
    async def test_get_nonexistent_queue(self, manager):
        assert manager.get_queue("nope") is None

    @pytest.mark.asyncio
    async def test_list_queues(self, manager):
        await manager.create_queue("q1")
        await manager.create_queue("q2")
        queues = manager.list_queues()
        assert set(queues) == {"q1", "q2"}

    @pytest.mark.asyncio
    async def test_queue_info(self, manager):
        queue = await manager.create_queue("test_q")
        await queue.message_store.append("k1", b"v1")
        info = await manager.get_queue_info("test_q")
        assert info.name == "test_q"
        assert info.message_count == 1

    @pytest.mark.asyncio
    async def test_produce_consume_via_queue(self, manager):
        queue = await manager.create_queue("test_q")
        offset = await queue.message_store.append("k1", b"v1")
        assert offset == 0
        messages = await queue.message_store.read(0)
        assert len(messages) == 1
        assert messages[0].value == b"v1"
