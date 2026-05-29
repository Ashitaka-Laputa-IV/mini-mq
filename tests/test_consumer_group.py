import pytest
import asyncio
from pathlib import Path

from mini_mq.config import (
    StorageConfig,
    ConsumerGroupConfig,
    DeliverySemantics,
)
from mini_mq.storage.message_store import MessageStore
from mini_mq.storage.offset_store import OffsetStore
from mini_mq.queue.consumer_group import ConsumerGroup, ConsumerGroupManager


@pytest.fixture
def tmp_dir(tmp_path):
    d = tmp_path / "data"
    d.mkdir(parents=True, exist_ok=True)
    return d


@pytest.fixture
def storage_config(tmp_dir):
    return StorageConfig(
        data_dir=tmp_dir,
        segment_max_bytes=1024 * 1024,
        fsync_interval_messages=1,
        fsync_interval_ms=100,
    )


@pytest.fixture
async def stores(storage_config, tmp_dir):
    msg_store = MessageStore("test_q", storage_config)
    offset_store = OffsetStore("test_q", tmp_dir)
    yield msg_store, offset_store
    await msg_store.close()
    await offset_store.close()


@pytest.fixture
def group_config():
    return ConsumerGroupConfig(
        ack_timeout_seconds=2,
        max_retries=3,
        dead_letter_queue_suffix=".dlq",
    )


class TestConsumerGroup:
    @pytest.mark.asyncio
    async def test_add_remove_consumer(self, stores, group_config):
        msg_store, offset_store = stores
        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        assert group.consumer_count == 1
        assert "c1" in group.consumer_ids

        await group.remove_consumer("c1")
        assert group.consumer_count == 0

    @pytest.mark.asyncio
    async def test_consume_messages(self, stores, group_config):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"v1")
        await msg_store.append("k2", b"v2")

        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        messages = await group.consume("c1", max_messages=10)
        assert len(messages) == 2
        assert messages[0].key == "k1"
        assert messages[1].key == "k2"

    @pytest.mark.asyncio
    async def test_ack_advances_offset(self, stores, group_config):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"v1")
        await msg_store.append("k2", b"v2")

        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        messages = await group.consume("c1")
        assert len(messages) == 2

        await group.ack(messages[0].offset)
        await group.ack(messages[1].offset)

        committed = await offset_store.get("g1")
        assert committed == 1

    @pytest.mark.asyncio
    async def test_consume_after_ack_skips_committed(self, stores, group_config):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"v1")
        await msg_store.append("k2", b"v2")
        await msg_store.append("k3", b"v3")

        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        messages = await group.consume("c1")
        await group.ack(messages[1].offset)

        messages2 = await group.consume("c1")
        assert len(messages2) == 0

    @pytest.mark.asyncio
    async def test_at_most_once_auto_commits(self, stores, group_config):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"v1")

        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_MOST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        messages = await group.consume("c1")
        assert len(messages) == 1

        committed = await offset_store.get("g1")
        assert committed == 0

    @pytest.mark.asyncio
    async def test_unknown_consumer_raises(self, stores, group_config):
        msg_store, offset_store = stores
        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        with pytest.raises(ValueError, match="not in group"):
            await group.consume("unknown")

    @pytest.mark.asyncio
    async def test_pending_messages_not_redelivered(self, stores, group_config):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"v1")
        await msg_store.append("k2", b"v2")

        group = ConsumerGroup(
            "g1", "test_q", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE, group_config,
        )
        await group.add_consumer("c1")
        messages1 = await group.consume("c1", max_messages=1)
        assert len(messages1) == 1

        messages2 = await group.consume("c1", max_messages=10)
        assert len(messages2) == 1
        assert messages2[0].key == "k2"


class TestConsumerGroupManager:
    @pytest.mark.asyncio
    async def test_get_or_create_group(self, storage_config, tmp_dir, group_config):
        manager = ConsumerGroupManager(group_config)
        msg_store = MessageStore("q1", storage_config)
        offset_store = OffsetStore("q1", tmp_dir)

        group = await manager.get_or_create_group(
            "q1", "g1", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE,
        )
        assert group.group_id == "g1"

        group2 = await manager.get_or_create_group(
            "q1", "g1", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE,
        )
        assert group2 is group

        await manager.stop_all()
        await msg_store.close()
        await offset_store.close()

    @pytest.mark.asyncio
    async def test_remove_group(self, storage_config, tmp_dir, group_config):
        manager = ConsumerGroupManager(group_config)
        msg_store = MessageStore("q1", storage_config)
        offset_store = OffsetStore("q1", tmp_dir)

        await manager.get_or_create_group(
            "q1", "g1", msg_store, offset_store,
            DeliverySemantics.AT_LEAST_ONCE,
        )
        await manager.remove_group("q1", "g1")
        assert manager.get_group("q1", "g1") is None

        await manager.stop_all()
        await msg_store.close()
        await offset_store.close()
