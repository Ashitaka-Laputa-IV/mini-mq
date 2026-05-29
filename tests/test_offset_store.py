import pytest
from pathlib import Path

from mini_mq.storage.offset_store import OffsetStore


@pytest.fixture
def tmp_dir(tmp_path):
    return tmp_path / "data"


@pytest.fixture
async def offset_store(tmp_dir):
    store = OffsetStore("test_queue", tmp_dir)
    yield store
    await store.close()


class TestOffsetStore:
    @pytest.mark.asyncio
    async def test_commit_and_get(self, offset_store):
        await offset_store.commit("group1", 10)
        result = await offset_store.get("group1")
        assert result == 10

    @pytest.mark.asyncio
    async def test_get_nonexistent_group(self, offset_store):
        result = await offset_store.get("nonexistent")
        assert result is None

    @pytest.mark.asyncio
    async def test_commit_only_advances_forward(self, offset_store):
        await offset_store.commit("group1", 10)
        await offset_store.commit("group1", 5)
        result = await offset_store.get("group1")
        assert result == 10

    @pytest.mark.asyncio
    async def test_multiple_groups(self, offset_store):
        await offset_store.commit("group1", 10)
        await offset_store.commit("group2", 20)
        all_offsets = await offset_store.get_all()
        assert all_offsets == {"group1": 10, "group2": 20}

    @pytest.mark.asyncio
    async def test_remove_group(self, offset_store):
        await offset_store.commit("group1", 10)
        await offset_store.remove_group("group1")
        result = await offset_store.get("group1")
        assert result is None

    @pytest.mark.asyncio
    async def test_persistence(self, tmp_dir):
        store1 = OffsetStore("persist_queue", tmp_dir)
        await store1.commit("group1", 42)
        await store1.close()

        store2 = OffsetStore("persist_queue", tmp_dir)
        result = await store2.get("group1")
        assert result == 42
        await store2.close()

    @pytest.mark.asyncio
    async def test_sequential_commits(self, offset_store):
        for i in range(100):
            await offset_store.commit("group1", i)
        result = await offset_store.get("group1")
        assert result == 99
