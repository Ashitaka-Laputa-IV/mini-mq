import pytest
import base64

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


class TestParseCommand:
    def test_parse_produce(self):
        raw = '{"action": "produce", "queue": "q1", "key": "k1", "value": "aGVsbG8=", "ack_mode": "sync"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, ProduceCommand)
        assert cmd.queue == "q1"
        assert cmd.key == "k1"
        assert cmd.get_value_bytes() == b"hello"
        assert cmd.ack_mode == "sync"

    def test_parse_consume(self):
        raw = '{"action": "consume", "queue": "q1", "group": "g1", "max_messages": 5}'
        cmd = parse_command(raw)
        assert isinstance(cmd, ConsumeCommand)
        assert cmd.queue == "q1"
        assert cmd.group == "g1"
        assert cmd.max_messages == 5

    def test_parse_ack(self):
        raw = '{"action": "ack", "queue": "q1", "group": "g1", "offset": 42}'
        cmd = parse_command(raw)
        assert isinstance(cmd, AckCommand)
        assert cmd.offset == 42

    def test_parse_create_queue(self):
        raw = '{"action": "create_queue", "queue": "q1", "delivery_semantics": "at_most_once"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, CreateQueueCommand)
        assert cmd.delivery_semantics == "at_most_once"

    def test_parse_delete_queue(self):
        raw = '{"action": "delete_queue", "queue": "q1"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, DeleteQueueCommand)

    def test_parse_list_queues(self):
        raw = '{"action": "list_queues"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, ListQueuesCommand)

    def test_parse_subscribe(self):
        raw = '{"action": "subscribe", "queue": "q1", "group": "g1"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, SubscribeCommand)

    def test_parse_unsubscribe(self):
        raw = '{"action": "unsubscribe", "queue": "q1", "group": "g1"}'
        cmd = parse_command(raw)
        assert isinstance(cmd, UnsubscribeCommand)

    def test_unknown_action_raises(self):
        with pytest.raises(ValueError, match="Unknown action"):
            parse_command('{"action": "unknown"}')

    def test_invalid_json_raises(self):
        with pytest.raises(Exception):
            parse_command("not json")


class TestProduceCommand:
    def test_value_encoding(self):
        original = b"\x00\x01\x02\xff"
        encoded = base64.b64encode(original).decode("ascii")
        cmd = ProduceCommand(queue="q", key="k", value=encoded)
        assert cmd.get_value_bytes() == original

    def test_to_json(self):
        cmd = ProduceCommand(queue="q1", key="k1", value="aGVsbG8=")
        json_str = cmd.to_json()
        assert "produce" in json_str
        assert "q1" in json_str


class TestResponse:
    def test_success_response(self):
        resp = Response(success=True, data={"offset": 42})
        json_str = resp.to_json()
        parsed = Response.from_json(json_str)
        assert parsed.success is True
        assert parsed.data == {"offset": 42}
        assert parsed.error is None

    def test_error_response(self):
        resp = Response(success=False, error="queue not found")
        json_str = resp.to_json()
        parsed = Response.from_json(json_str)
        assert parsed.success is False
        assert parsed.error == "queue not found"


class TestEncodeValue:
    def test_encode_value(self):
        result = encode_value(b"hello")
        assert result == "aGVsbG8="
