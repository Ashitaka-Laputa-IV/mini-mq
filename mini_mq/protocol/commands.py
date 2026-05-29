import json
import base64
from dataclasses import dataclass, field, asdict
from typing import Any, Optional


@dataclass
class Command:
    action: str

    def to_dict(self) -> dict:
        return asdict(self)

    def to_json(self) -> str:
        return json.dumps(self.to_dict(), ensure_ascii=False)


@dataclass
class ProduceCommand(Command):
    action: str = field(default="produce", init=False)
    queue: str = ""
    key: str = ""
    value: str = ""
    ack_mode: str = "sync"

    @classmethod
    def from_dict(cls, data: dict) -> "ProduceCommand":
        return cls(
            queue=data.get("queue", ""),
            key=data.get("key", ""),
            value=data.get("value", ""),
            ack_mode=data.get("ack_mode", "sync"),
        )

    def get_value_bytes(self) -> bytes:
        return base64.b64decode(self.value)


@dataclass
class ConsumeCommand(Command):
    action: str = field(default="consume", init=False)
    queue: str = ""
    group: str = ""
    max_messages: int = 10

    @classmethod
    def from_dict(cls, data: dict) -> "ConsumeCommand":
        return cls(
            queue=data.get("queue", ""),
            group=data.get("group", ""),
            max_messages=data.get("max_messages", 10),
        )


@dataclass
class AckCommand(Command):
    action: str = field(default="ack", init=False)
    queue: str = ""
    group: str = ""
    offset: int = 0

    @classmethod
    def from_dict(cls, data: dict) -> "AckCommand":
        return cls(
            queue=data.get("queue", ""),
            group=data.get("group", ""),
            offset=data.get("offset", 0),
        )


@dataclass
class CreateQueueCommand(Command):
    action: str = field(default="create_queue", init=False)
    queue: str = ""
    delivery_semantics: str = "at_least_once"

    @classmethod
    def from_dict(cls, data: dict) -> "CreateQueueCommand":
        return cls(
            queue=data.get("queue", ""),
            delivery_semantics=data.get("delivery_semantics", "at_least_once"),
        )


@dataclass
class DeleteQueueCommand(Command):
    action: str = field(default="delete_queue", init=False)
    queue: str = ""

    @classmethod
    def from_dict(cls, data: dict) -> "DeleteQueueCommand":
        return cls(queue=data.get("queue", ""))


@dataclass
class ListQueuesCommand(Command):
    action: str = field(default="list_queues", init=False)

    @classmethod
    def from_dict(cls, data: dict) -> "ListQueuesCommand":
        return cls()


@dataclass
class SubscribeCommand(Command):
    action: str = field(default="subscribe", init=False)
    queue: str = ""
    group: str = ""

    @classmethod
    def from_dict(cls, data: dict) -> "SubscribeCommand":
        return cls(
            queue=data.get("queue", ""),
            group=data.get("group", ""),
        )


@dataclass
class UnsubscribeCommand(Command):
    action: str = field(default="unsubscribe", init=False)
    queue: str = ""
    group: str = ""

    @classmethod
    def from_dict(cls, data: dict) -> "UnsubscribeCommand":
        return cls(
            queue=data.get("queue", ""),
            group=data.get("group", ""),
        )


COMMAND_MAP: dict[str, type[Command]] = {
    "produce": ProduceCommand,
    "consume": ConsumeCommand,
    "ack": AckCommand,
    "create_queue": CreateQueueCommand,
    "delete_queue": DeleteQueueCommand,
    "list_queues": ListQueuesCommand,
    "subscribe": SubscribeCommand,
    "unsubscribe": UnsubscribeCommand,
}


@dataclass
class Response:
    success: bool
    data: Any = None
    error: Optional[str] = None

    def to_json(self) -> str:
        return json.dumps(
            {"success": self.success, "data": self.data, "error": self.error},
            ensure_ascii=False,
        )

    @classmethod
    def from_json(cls, raw: str) -> "Response":
        data = json.loads(raw)
        return cls(
            success=data.get("success", False),
            data=data.get("data"),
            error=data.get("error"),
        )


def parse_command(raw: str) -> Command:
    data = json.loads(raw)
    action = data.get("action", "")
    cmd_cls = COMMAND_MAP.get(action)
    if cmd_cls is None:
        raise ValueError(f"Unknown action: {action}")
    return cmd_cls.from_dict(data)


def encode_value(raw_bytes: bytes) -> str:
    return base64.b64encode(raw_bytes).decode("ascii")
