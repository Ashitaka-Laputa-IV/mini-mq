import asyncio
import shutil
import logging
from dataclasses import dataclass
from typing import Optional

from mini_mq.config import BrokerConfig, DeliverySemantics
from mini_mq.storage.message_store import MessageStore
from mini_mq.storage.offset_store import OffsetStore
from mini_mq.storage.retention import RetentionManager

logger = logging.getLogger(__name__)


@dataclass
class QueueInfo:
    name: str
    delivery_semantics: DeliverySemantics
    message_count: int
    consumer_groups: list[str]


class Queue:
    def __init__(
        self,
        name: str,
        config: BrokerConfig,
        delivery_semantics: DeliverySemantics = DeliverySemantics.AT_LEAST_ONCE,
    ):
        self.name = name
        self.delivery_semantics = delivery_semantics
        self.message_store = MessageStore(name, config.storage)
        self.offset_store = OffsetStore(name, config.storage.data_dir)
        self.retention_manager = RetentionManager(
            self.message_store, self.offset_store, config.retention
        )
        self._config = config

    async def start(self):
        await self.retention_manager.start()

    async def stop(self):
        await self.retention_manager.stop()
        await self.message_store.close()
        await self.offset_store.close()

    async def get_info(self) -> QueueInfo:
        offsets = await self.offset_store.get_all()
        return QueueInfo(
            name=self.name,
            delivery_semantics=self.delivery_semantics,
            message_count=self.message_store.next_offset,
            consumer_groups=list(offsets.keys()),
        )


class QueueManager:
    def __init__(self, config: BrokerConfig):
        self._config = config
        self._queues: dict[str, Queue] = {}
        self._lock = asyncio.Lock()

    async def create_queue(
        self,
        name: str,
        delivery_semantics: DeliverySemantics = DeliverySemantics.AT_LEAST_ONCE,
    ) -> Queue:
        async with self._lock:
            if name in self._queues:
                raise ValueError(f"Queue '{name}' already exists")
            queue = Queue(name, self._config, delivery_semantics)
            await queue.start()
            self._queues[name] = queue
            logger.info("Created queue: %s (semantics=%s)", name, delivery_semantics.value)
            return queue

    async def delete_queue(self, name: str):
        async with self._lock:
            if name not in self._queues:
                raise ValueError(f"Queue '{name}' does not exist")
            queue = self._queues.pop(name)
            await queue.stop()
            queue_dir = self._config.storage.data_dir / name
            if queue_dir.exists():
                shutil.rmtree(queue_dir, ignore_errors=True)
            logger.info("Deleted queue: %s", name)

    def get_queue(self, name: str) -> Optional[Queue]:
        return self._queues.get(name)

    def list_queues(self) -> list[str]:
        return list(self._queues.keys())

    async def get_queue_info(self, name: str) -> Optional[QueueInfo]:
        queue = self._queues.get(name)
        if queue is None:
            return None
        return await queue.get_info()

    async def stop_all(self):
        for queue in self._queues.values():
            await queue.stop()
        self._queues.clear()
