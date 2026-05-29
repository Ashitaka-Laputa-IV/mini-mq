import pytest
import asyncio
from pathlib import Path

from mini_mq.config import StorageConfig
from mini_mq.storage.message_store import MessageStore, Message


@pytest.fixture
def tmp_data_dir(tmp_path):
    return tmp_path / "data"


@pytest.fixture
def storage_config(tmp_data_dir):
    return StorageConfig(
        data_dir=tmp_data_dir,
        segment_max_bytes=512,
        fsync_interval_messages=1,
        fsync_interval_ms=100,
    )


@pytest.fixture
async def store(storage_config):
    s = MessageStore("test_queue", storage_config)
    yield s
    await s.close()


class TestMessage:
    def test_encode_decode_roundtrip(self):
        msg = Message(offset=0, timestamp=1700000000.123, key="my-key", value=b"hello world")
        encoded = msg.encode()
        decoded, pos = Message.decode(encoded)
        assert decoded.offset == msg.offset
        assert decoded.key == msg.key
        assert decoded.value == msg.value
        assert pos == len(encoded)

    def test_encode_decode_empty_key(self):
        msg = Message(offset=42, timestamp=1700000000.0, key="", value=b"\x00\x01\x02")
        encoded = msg.encode()
        decoded, pos = Message.decode(encoded)
        assert decoded.key == ""
        assert decoded.value == b"\x00\x01\x02"

    def test_encode_decode_large_value(self):
        large_value = b"x" * 100_000
        msg = Message(offset=1, timestamp=1.0, key="big", value=large_value)
        encoded = msg.encode()
        decoded, _ = Message.decode(encoded)
        assert decoded.value == large_value


class TestMessageStore:
    @pytest.mark.asyncio
    async def test_append_and_read(self, store):
        offset = await store.append("key1", b"value1")
        assert offset == 0
        offset2 = await store.append("key2", b"value2")
        assert offset2 == 1

        messages = await store.read(0)
        assert len(messages) == 2
        assert messages[0].key == "key1"
        assert messages[0].value == b"value1"
        assert messages[1].key == "key2"
        assert messages[1].value == b"value2"

    @pytest.mark.asyncio
    async def test_read_from_offset(self, store):
        await store.append("k1", b"v1")
        await store.append("k2", b"v2")
        await store.append("k3", b"v3")

        messages = await store.read(1)
        assert len(messages) == 2
        assert messages[0].key == "k2"
        assert messages[1].key == "k3"

    @pytest.mark.asyncio
    async def test_read_with_max_messages(self, store):
        for i in range(5):
            await store.append(f"k{i}", f"v{i}".encode())

        messages = await store.read(0, max_messages=3)
        assert len(messages) == 3

    @pytest.mark.asyncio
    async def test_read_empty(self, store):
        messages = await store.read(0)
        assert messages == []

    @pytest.mark.asyncio
    async def test_next_offset(self, store):
        assert store.next_offset == 0
        await store.append("k", b"v")
        assert store.next_offset == 1

    @pytest.mark.asyncio
    async def test_segment_rolling(self, storage_config, tmp_data_dir):
        store = MessageStore("roll_test", storage_config)
        for i in range(50):
            await store.append(f"key{i}", b"x" * 50)
        assert len(store.segments) > 1
        await store.close()

    @pytest.mark.asyncio
    async def test_persistence_across_restarts(self, storage_config, tmp_data_dir):
        store1 = MessageStore("persist_test", storage_config)
        await store1.append("k1", b"v1")
        await store1.append("k2", b"v2")
        await store1.close()

        store2 = MessageStore("persist_test", storage_config)
        messages = await store2.read(0)
        assert len(messages) == 2
        assert messages[0].key == "k1"
        assert messages[1].key == "k2"
        assert store2.next_offset == 2
        await store2.close()

    @pytest.mark.asyncio
    async def test_delete_segments(self, store):
        for i in range(30):
            await store.append(f"k{i}", b"x" * 50)

        old_segments = store.get_segments_before_offset(5)
        if old_segments:
            store.delete_segments(old_segments)
            messages = await store.read(0)
            if messages:
                assert messages[0].offset >= 5
