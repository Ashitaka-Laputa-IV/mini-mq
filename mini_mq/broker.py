import logging
from aiohttp import web

from mini_mq.config import BrokerConfig
from mini_mq.queue.queue_manager import QueueManager
from mini_mq.queue.consumer_group import ConsumerGroupManager
from mini_mq.network.ws_handler import WebSocketHandler

logger = logging.getLogger(__name__)


class Broker:
    def __init__(self, config: BrokerConfig | None = None):
        self.config = config or BrokerConfig()
        self.config.storage.data_dir.mkdir(parents=True, exist_ok=True)
        self.queue_manager = QueueManager(self.config)
        self.consumer_group_manager = ConsumerGroupManager(self.config.consumer_group)
        self._ws_handler = WebSocketHandler(self)
        self._app: web.Application | None = None
        self._runner: web.AppRunner | None = None

    def create_app(self) -> web.Application:
        app = web.Application()
        app.router.add_get("/ws", self._ws_handler.handle_ws)
        app.router.add_get("/health", self._health_check)
        app.router.add_get("/queues", self._list_queues_http)
        return app

    async def start(self):
        self._app = self.create_app()
        self._runner = web.AppRunner(self._app)
        await self._runner.setup()
        site = web.TCPSite(
            self._runner,
            self.config.network.host,
            self.config.network.port,
        )
        await site.start()
        logger.info(
            "MiniMQ Broker started on %s:%d",
            self.config.network.host,
            self.config.network.port,
        )

    async def stop(self):
        if self._runner is not None:
            await self._runner.cleanup()
        await self.consumer_group_manager.stop_all()
        await self.queue_manager.stop_all()
        logger.info("MiniMQ Broker stopped")

    async def _health_check(self, request: web.Request) -> web.Response:
        return web.json_response({"status": "ok"})

    async def _list_queues_http(self, request: web.Request) -> web.Response:
        queues = self.queue_manager.list_queues()
        return web.json_response({"queues": queues})
