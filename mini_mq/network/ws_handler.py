import logging
import uuid
from typing import Optional

from aiohttp import web, WSMsgType

from mini_mq.protocol.commands import (
    parse_command,
    ProduceCommand,
    ConsumeCommand,
    AckCommand,
    CreateQueueCommand,
    DeleteQueueCommand,
    ListQueuesCommand,
    SubscribeCommand,
    UnsubscribeCommand,
    Response,
    encode_value,
)

logger = logging.getLogger(__name__)


class WebSocketHandler:
    def __init__(self, broker):
        self._broker = broker
        self._connections: dict[str, web.WebSocketResponse] = {}

    async def handle_ws(self, request: web.Request) -> web.WebSocketResponse:
        ws = web.WebSocketResponse()
        await ws.prepare(request)

        consumer_id = str(uuid.uuid4())
        self._connections[consumer_id] = ws
        logger.info("WebSocket connected: %s", consumer_id)

        try:
            async for msg in ws:
                if msg.type == WSMsgType.TEXT:
                    await self._handle_message(consumer_id, ws, msg.data)
                elif msg.type == WSMsgType.ERROR:
                    logger.error(
                        "WebSocket error for %s: %s", consumer_id, ws.exception()
                    )
        finally:
            await self._cleanup_consumer(consumer_id)
            del self._connections[consumer_id]
            logger.info("WebSocket disconnected: %s", consumer_id)

        return ws

    async def _handle_message(
        self, consumer_id: str, ws: web.WebSocketResponse, raw: str
    ):
        try:
            command = parse_command(raw)
        except Exception as e:
            await self._send(ws, Response(success=False, error=str(e)))
            return

        try:
            response = await self._dispatch(consumer_id, command)
        except Exception as e:
            logger.exception("Error handling command: %s", command.action)
            response = Response(success=False, error=str(e))

        await self._send(ws, response)

    async def _dispatch(self, consumer_id: str, command) -> Response:
        if isinstance(command, CreateQueueCommand):
            return await self._handle_create_queue(command)
        elif isinstance(command, DeleteQueueCommand):
            return await self._handle_delete_queue(command)
        elif isinstance(command, ListQueuesCommand):
            return await self._handle_list_queues()
        elif isinstance(command, ProduceCommand):
            return await self._handle_produce(command)
        elif isinstance(command, SubscribeCommand):
            return await self._handle_subscribe(consumer_id, command)
        elif isinstance(command, UnsubscribeCommand):
            return await self._handle_unsubscribe(consumer_id, command)
        elif isinstance(command, ConsumeCommand):
            return await self._handle_consume(consumer_id, command)
        elif isinstance(command, AckCommand):
            return await self._handle_ack(command)
        else:
            return Response(success=False, error=f"Unhandled command: {command.action}")

    async def _handle_create_queue(self, cmd: CreateQueueCommand) -> Response:
        from mini_mq.config import DeliverySemantics

        semantics = DeliverySemantics(cmd.delivery_semantics)
        queue = await self._broker.queue_manager.create_queue(cmd.queue, semantics)
        info = await queue.get_info()
        return Response(success=True, data={
            "queue": info.name,
            "delivery_semantics": info.delivery_semantics.value,
        })

    async def _handle_delete_queue(self, cmd: DeleteQueueCommand) -> Response:
        await self._broker.queue_manager.delete_queue(cmd.queue)
        return Response(success=True, data={"deleted": cmd.queue})

    async def _handle_list_queues(self) -> Response:
        queues = self._broker.queue_manager.list_queues()
        return Response(success=True, data={"queues": queues})

    async def _handle_produce(self, cmd: ProduceCommand) -> Response:
        queue = self._broker.queue_manager.get_queue(cmd.queue)
        if queue is None:
            return Response(success=False, error=f"Queue '{cmd.queue}' not found")
        value_bytes = cmd.get_value_bytes()
        offset = await queue.message_store.append(cmd.key, value_bytes)
        return Response(success=True, data={"offset": offset, "queue": cmd.queue})

    async def _handle_subscribe(self, consumer_id: str, cmd: SubscribeCommand) -> Response:
        queue = self._broker.queue_manager.get_queue(cmd.queue)
        if queue is None:
            return Response(success=False, error=f"Queue '{cmd.queue}' not found")
        group = await self._broker.consumer_group_manager.get_or_create_group(
            cmd.queue, cmd.group, queue.message_store, queue.offset_store,
            queue.delivery_semantics,
        )
        await group.add_consumer(consumer_id)
        return Response(success=True, data={
            "subscribed": cmd.queue,
            "group": cmd.group,
            "consumer_id": consumer_id,
        })

    async def _handle_unsubscribe(self, consumer_id: str, cmd: UnsubscribeCommand) -> Response:
        group = self._broker.consumer_group_manager.get_group(cmd.queue, cmd.group)
        if group is None:
            return Response(success=False, error=f"Group '{cmd.group}' not found")
        await group.remove_consumer(consumer_id)
        if group.consumer_count == 0:
            await self._broker.consumer_group_manager.remove_group(cmd.queue, cmd.group)
        return Response(success=True, data={
            "unsubscribed": cmd.queue,
            "group": cmd.group,
        })

    async def _handle_consume(self, consumer_id: str, cmd: ConsumeCommand) -> Response:
        group = self._broker.consumer_group_manager.get_group(cmd.queue, cmd.group)
        if group is None:
            return Response(success=False, error=f"Group '{cmd.group}' not found")
        messages = await group.consume(consumer_id, cmd.max_messages)
        msg_data = [
            {
                "offset": m.offset,
                "timestamp": m.timestamp,
                "key": m.key,
                "value": encode_value(m.value),
            }
            for m in messages
        ]
        return Response(success=True, data={"messages": msg_data})

    async def _handle_ack(self, cmd: AckCommand) -> Response:
        group = self._broker.consumer_group_manager.get_group(cmd.queue, cmd.group)
        if group is None:
            return Response(success=False, error=f"Group '{cmd.group}' not found")
        await group.ack(cmd.offset)
        return Response(success=True, data={"acked": cmd.offset})

    async def _cleanup_consumer(self, consumer_id: str):
        for queue_name in self._broker.queue_manager.list_queues():
            for group in self._broker.consumer_group_manager.get_groups_for_queue(queue_name):
                if consumer_id in group.consumer_ids:
                    await group.remove_consumer(consumer_id)
                    if group.consumer_count == 0:
                        await self._broker.consumer_group_manager.remove_group(
                            queue_name, group.group_id
                        )

    async def _send(self, ws: web.WebSocketResponse, response: Response):
        try:
            await ws.send_str(response.to_json())
        except Exception:
            logger.error("Failed to send WebSocket message")
