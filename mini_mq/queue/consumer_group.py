import asyncio
import time
import logging
from dataclasses import dataclass, field
from typing import Optional

from mini_mq.config import DeliverySemantics, ConsumerGroupConfig
from mini_mq.storage.message_store import MessageStore, Message
from mini_mq.storage.offset_store import OffsetStore

logger = logging.getLogger(__name__)


@dataclass
class PendingMessage:
    message: Message
    consumer_id: str
    dispatched_at: float
    retry_count: int = 0


@dataclass
class Consumer:
    id: str
    ws: Optional[object] = None


class ConsumerGroup:
    def __init__(
        self,
        group_id: str,
        queue_name: str,
        message_store: MessageStore,
        offset_store: OffsetStore,
        delivery_semantics: DeliverySemantics,
        config: ConsumerGroupConfig,
    ):
        self.group_id = group_id
        self.queue_name = queue_name
        self._message_store = message_store
        self._offset_store = offset_store
        self._delivery_semantics = delivery_semantics
        self._config = config
        self._consumers: dict[str, Consumer] = {}
        self._pending: dict[int, PendingMessage] = {}
        self._retry_counts: dict[int, int] = {}
        self._lock = asyncio.Lock()
        self._dlq_store: Optional[MessageStore] = None
        self._redelivery_task: Optional[asyncio.Task] = None

    def set_dlq_store(self, dlq_store: MessageStore):
        self._dlq_store = dlq_store

    async def start(self):
        if self._delivery_semantics == DeliverySemantics.AT_LEAST_ONCE:
            self._redelivery_task = asyncio.create_task(self._redelivery_loop())

    async def stop(self):
        if self._redelivery_task is not None:
            self._redelivery_task.cancel()
            try:
                await self._redelivery_task
            except asyncio.CancelledError:
                pass
            self._redelivery_task = None

    async def add_consumer(self, consumer_id: str, ws=None) -> Consumer:
        async with self._lock:
            consumer = Consumer(id=consumer_id, ws=ws)
            self._consumers[consumer_id] = consumer
            logger.info(
                "Consumer %s joined group %s on queue %s",
                consumer_id, self.group_id, self.queue_name,
            )
            return consumer

    async def remove_consumer(self, consumer_id: str):
        async with self._lock:
            self._consumers.pop(consumer_id, None)
            to_requeue = []
            for offset, pm in list(self._pending.items()):
                if pm.consumer_id == consumer_id:
                    to_requeue.append(pm.message)
                    del self._pending[offset]
            if to_requeue and self._delivery_semantics == DeliverySemantics.AT_LEAST_ONCE:
                for msg in to_requeue:
                    self._retry_counts[msg.offset] = self._retry_counts.get(msg.offset, 0) + 1
            logger.info(
                "Consumer %s left group %s on queue %s",
                consumer_id, self.group_id, self.queue_name,
            )

    @property
    def consumer_count(self) -> int:
        return len(self._consumers)

    @property
    def consumer_ids(self) -> list[str]:
        return list(self._consumers.keys())

    async def consume(self, consumer_id: str, max_messages: int = 10) -> list[Message]:
        async with self._lock:
            if consumer_id not in self._consumers:
                raise ValueError(f"Consumer {consumer_id} not in group {self.group_id}")

            committed_offset = await self._offset_store.get(self.group_id)
            start_offset = (committed_offset or -1) + 1

            pending_offsets = set(self._pending.keys())
            messages = await self._message_store.read(start_offset, max_messages=max_messages * 2)
            result = []
            for msg in messages:
                if msg.offset in pending_offsets:
                    continue
                if len(result) >= max_messages:
                    break
                result.append(msg)
                self._pending[msg.offset] = PendingMessage(
                    message=msg,
                    consumer_id=consumer_id,
                    dispatched_at=time.monotonic(),
                    retry_count=self._retry_counts.get(msg.offset, 0),
                )

            if self._delivery_semantics == DeliverySemantics.AT_MOST_ONCE:
                for msg in result:
                    await self._offset_store.commit(self.group_id, msg.offset)
                self._pending.clear()

            return result

    async def ack(self, offset: int):
        async with self._lock:
            if offset in self._pending:
                del self._pending[offset]
            self._retry_counts.pop(offset, None)
            await self._offset_store.commit(self.group_id, offset)

    async def _redelivery_loop(self):
        while True:
            try:
                await self._check_timeouts()
            except Exception as e:
                logger.error("Redelivery check error: %s", e)
            await asyncio.sleep(self._config.ack_timeout_seconds / 2)

    async def _check_timeouts(self):
        async with self._lock:
            if not self._consumers:
                return
            now = time.monotonic()
            timeout = self._config.ack_timeout_seconds
            to_redeliver = []
            to_dlq = []
            for offset, pm in list(self._pending.items()):
                if now - pm.dispatched_at < timeout:
                    continue
                retry_count = self._retry_counts.get(offset, 0) + 1
                if retry_count >= self._config.max_retries:
                    to_dlq.append(pm.message)
                    del self._pending[offset]
                    self._retry_counts.pop(offset, None)
                    logger.warning(
                        "Message offset=%d sent to DLQ after %d retries",
                        offset, retry_count,
                    )
                else:
                    self._retry_counts[offset] = retry_count
                    to_redeliver.append(pm.message)
                    del self._pending[offset]

        for msg in to_dlq:
            if self._dlq_store is not None:
                await self._dlq_store.append(msg.key, msg.value)

        if to_redeliver and self._consumers:
            logger.info(
                "Redelivering %d messages in group %s",
                len(to_redeliver), self.group_id,
            )


class ConsumerGroupManager:
    def __init__(self, config: ConsumerGroupConfig):
        self._config = config
        self._groups: dict[str, dict[str, ConsumerGroup]] = {}

    def _key(self, queue_name: str, group_id: str) -> str:
        return f"{queue_name}:{group_id}"

    async def get_or_create_group(
        self,
        queue_name: str,
        group_id: str,
        message_store: MessageStore,
        offset_store: OffsetStore,
        delivery_semantics: DeliverySemantics,
    ) -> ConsumerGroup:
        key = self._key(queue_name, group_id)
        if queue_name not in self._groups:
            self._groups[queue_name] = {}
        if group_id not in self._groups[queue_name]:
            group = ConsumerGroup(
                group_id=group_id,
                queue_name=queue_name,
                message_store=message_store,
                offset_store=offset_store,
                delivery_semantics=delivery_semantics,
                config=self._config,
            )
            dlq_name = f"{queue_name}{self._config.dead_letter_queue_suffix}"
            dlq_store = MessageStore(dlq_name, message_store._config)
            group.set_dlq_store(dlq_store)
            await group.start()
            self._groups[queue_name][group_id] = group
        return self._groups[queue_name][group_id]

    def get_group(self, queue_name: str, group_id: str) -> Optional[ConsumerGroup]:
        return self._groups.get(queue_name, {}).get(group_id)

    def get_groups_for_queue(self, queue_name: str) -> list[ConsumerGroup]:
        return list(self._groups.get(queue_name, {}).values())

    async def remove_group(self, queue_name: str, group_id: str):
        groups = self._groups.get(queue_name, {})
        group = groups.pop(group_id, None)
        if group is not None:
            await group.stop()

    async def stop_all(self):
        for queue_groups in self._groups.values():
            for group in queue_groups.values():
                await group.stop()
        self._groups.clear()
