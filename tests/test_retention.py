import pytest
import time
from pathlib import Path

from mini_mq.config import StorageConfig, RetentionConfig
from mini_mq.storage.message_store import MessageStore
from mini_mq.storage.offset_store import OffsetStore
from mini_mq.storage.retention import RetentionManager


@pytest.fixture
def tmp_dir(tmp_path):
    return tmp_path / "data"


@pytest.fixture
def storage_config(tmp_dir):
    return StorageConfig(
        data_dir=tmp_dir,
        segment_max_bytes=256,
        fsync_interval_messages=1,
        fsync_interval_ms=100,
    )


@pytest.fixture
async def stores(storage_config, tmp_dir):
    msg_store = MessageStore("retention_test", storage_config)
    offset_store = OffsetStore("retention_test", tmp_dir)
    yield msg_store, offset_store
    await msg_store.close()
    await offset_store.close()


class TestRetentionByTime:
    @pytest.mark.asyncio
    async def test_cleanup_old_segments(self, stores):
        msg_store, offset_store = stores
        for i in range(20):
            await msg_store.append(f"k{i}", b"x" * 30)

        assert len(msg_store.segments) > 1

        retention = RetentionManager(
            msg_store, offset_store, RetentionConfig(max_age_seconds=0)
        )
        await retention.run_cleanup()

        assert len(msg_store.segments) <= 1

    @pytest.mark.asyncio
    async def test_keep_segments_with_committed_offsets(self, stores):
        msg_store, offset_store = stores
        for i in range(20):
            await msg_store.append(f"k{i}", b"x" * 30)

        all_msgs = await msg_store.read(0)
        mid_msg = all_msgs[len(all_msgs) // 2]
        await offset_store.commit("group1", mid_msg.offset)

        retention = RetentionManager(
            msg_store, offset_store, RetentionConfig(max_age_seconds=0)
        )
        await retention.run_cleanup()

        remaining_msgs = await msg_store.read(0)
        if remaining_msgs:
            assert remaining_msgs[0].offset <= mid_msg.offset


class TestRetentionBySize:
    @pytest.mark.asyncio
    async def test_cleanup_by_size(self, stores):
        msg_store, offset_store = stores
        for i in range(30):
            await msg_store.append(f"k{i}", b"x" * 30)

        total_size = sum(seg.size for seg in msg_store.segments)
        assert total_size > 128

        retention = RetentionManager(
            msg_store,
            offset_store,
            RetentionConfig(max_size_bytes=128, max_age_seconds=999999),
        )
        await retention.run_cleanup()

        total_size_after = sum(seg.size for seg in msg_store.segments)
        assert total_size_after <= 128 or len(msg_store.segments) == 1

    @pytest.mark.asyncio
    async def test_no_cleanup_when_under_size_limit(self, stores):
        msg_store, offset_store = stores
        await msg_store.append("k1", b"small")

        initial_count = len(msg_store.segments)
        retention = RetentionManager(
            msg_store,
            offset_store,
            RetentionConfig(max_size_bytes=1024 * 1024, max_age_seconds=999999),
        )
        await retention.run_cleanup()

        assert len(msg_store.segments) == initial_count
