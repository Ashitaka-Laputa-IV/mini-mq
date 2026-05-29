import time
import asyncio
import logging
from typing import Optional

from mini_mq.config import RetentionConfig
from mini_mq.storage.message_store import MessageStore
from mini_mq.storage.offset_store import OffsetStore

logger = logging.getLogger(__name__)


class RetentionManager:
    def __init__(
        self,
        message_store: MessageStore,
        offset_store: OffsetStore,
        config: RetentionConfig,
    ):
        self._message_store = message_store
        self._offset_store = offset_store
        self._config = config
        self._task: Optional[asyncio.Task] = None

    async def run_cleanup(self):
        min_safe_offset = await self._get_min_committed_offset()
        await self._cleanup_by_time(min_safe_offset)
        await self._cleanup_by_size(min_safe_offset)

    async def _get_min_committed_offset(self) -> Optional[int]:
        all_offsets = await self._offset_store.get_all()
        if not all_offsets:
            return None
        return min(all_offsets.values())

    async def _cleanup_by_time(self, min_safe_offset: Optional[int]):
        now = time.time()
        cutoff_time = now - self._config.max_age_seconds
        segments = self._message_store.segments
        to_delete = []
        for seg in segments[:-1] if segments else []:
            messages = seg.read_messages()
            if not messages:
                to_delete.append(seg)
                continue
            last_msg = messages[-1]
            if last_msg.timestamp < cutoff_time:
                if min_safe_offset is None or last_msg.offset < min_safe_offset:
                    to_delete.append(seg)
        if to_delete:
            logger.info(
                "Deleting %d segments by time retention for queue %s",
                len(to_delete),
                self._message_store._queue_name,
            )
            self._message_store.delete_segments(to_delete)

    async def _cleanup_by_size(self, min_safe_offset: Optional[int]):
        total_size = sum(seg.size for seg in self._message_store.segments)
        if total_size <= self._config.max_size_bytes:
            return
        segments = self._message_store.segments
        to_delete = []
        for seg in segments[:-1] if segments else []:
            if min_safe_offset is not None and seg.base_offset >= min_safe_offset:
                break
            to_delete.append(seg)
            total_size -= seg.size
            if total_size <= self._config.max_size_bytes:
                break
        if to_delete:
            logger.info(
                "Deleting %d segments by size retention for queue %s",
                len(to_delete),
                self._message_store._queue_name,
            )
            self._message_store.delete_segments(to_delete)

    async def start(self):
        self._task = asyncio.create_task(self._cleanup_loop())

    async def _cleanup_loop(self):
        while True:
            try:
                await self.run_cleanup()
            except Exception as e:
                logger.error("Retention cleanup error: %s", e)
            await asyncio.sleep(self._config.cleanup_interval_seconds)

    async def stop(self):
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except asyncio.CancelledError:
                pass
            self._task = None
