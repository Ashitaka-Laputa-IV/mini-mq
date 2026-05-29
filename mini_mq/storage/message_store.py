import struct
import time
import asyncio
from pathlib import Path
from dataclasses import dataclass
from typing import Optional

from mini_mq.config import StorageConfig

HEADER_FMT = "!QQII"
HEADER_SIZE = struct.calcsize(HEADER_FMT)


@dataclass
class Message:
    offset: int
    timestamp: float
    key: str
    value: bytes

    def encode(self) -> bytes:
        key_bytes = self.key.encode("utf-8")
        header = struct.pack(
            HEADER_FMT,
            self.offset,
            int(self.timestamp * 1000),
            len(key_bytes),
            len(self.value),
        )
        return header + key_bytes + self.value

    @classmethod
    def decode(cls, data: bytes, pos: int = 0) -> tuple["Message", int]:
        header = struct.unpack_from(HEADER_FMT, data, pos)
        offset, timestamp_ms, key_len, value_len = header
        pos += HEADER_SIZE
        key = data[pos : pos + key_len].decode("utf-8")
        pos += key_len
        value = data[pos : pos + value_len]
        pos += value_len
        return cls(
            offset=offset,
            timestamp=timestamp_ms / 1000.0,
            key=key,
            value=value,
        ), pos


class Segment:
    def __init__(self, path: Path, base_offset: int, max_bytes: int):
        self._path = path
        self.base_offset = base_offset
        self._max_bytes = max_bytes
        self._file = None
        self._size = 0

    @property
    def path(self) -> Path:
        return self._path

    @property
    def size(self) -> int:
        return self._size

    def open(self):
        if self._file is None:
            existed = self._path.exists()
            self._file = open(self._path, "ab+")
            if existed:
                self._size = self._path.stat().st_size
                self._file.seek(0, 2)
            else:
                self._size = 0

    def close(self):
        if self._file is not None:
            self._file.close()
            self._file = None

    def append(self, msg: Message) -> int:
        data = msg.encode()
        self._file.write(data)
        self._size += len(data)
        return len(data)

    def fsync(self):
        if self._file is not None:
            self._file.flush()
            os_fsync(self._file)

    def is_full(self) -> bool:
        return self._size >= self._max_bytes

    def read_messages(self) -> list[Message]:
        if self._file is None:
            self.open()
        messages = []
        data = self._path.read_bytes()
        pos = 0
        while pos < len(data):
            try:
                msg, pos = Message.decode(data, pos)
                messages.append(msg)
            except (struct.error, UnicodeDecodeError):
                break
        return messages


def os_fsync(f):
    import os

    f.flush()
    os.fsync(f.fileno())


class MessageStore:
    def __init__(self, queue_name: str, config: StorageConfig):
        self._queue_name = queue_name
        self._config = config
        self._dir = config.data_dir / queue_name
        self._dir.mkdir(parents=True, exist_ok=True)
        self._segments: list[Segment] = []
        self._active_segment: Optional[Segment] = None
        self._next_offset = 0
        self._pending_writes = 0
        self._last_fsync_time = time.monotonic()
        self._fsync_lock = asyncio.Lock()
        self._load_segments()

    def _load_segments(self):
        segment_files = sorted(self._dir.glob("*.seg"))
        for sf in segment_files:
            base_offset = int(sf.stem)
            seg = Segment(sf, base_offset, self._config.segment_max_bytes)
            seg.open()
            self._segments.append(seg)
            messages = seg.read_messages()
            if messages:
                self._next_offset = messages[-1].offset + 1
        if self._segments:
            last = self._segments[-1]
            if not last.is_full():
                self._active_segment = last
        if self._active_segment is None:
            self._roll_new_segment()

    def _roll_new_segment(self):
        if self._active_segment is not None:
            self._active_segment.fsync()
            self._active_segment.close()
        seg_path = self._dir / f"{self._next_offset:020d}.seg"
        seg = Segment(seg_path, self._next_offset, self._config.segment_max_bytes)
        seg.open()
        self._segments.append(seg)
        self._active_segment = seg

    async def append(self, key: str, value: bytes) -> int:
        msg = Message(
            offset=self._next_offset,
            timestamp=time.time(),
            key=key,
            value=value,
        )
        self._next_offset += 1
        self._active_segment.append(msg)
        self._pending_writes += 1
        await self._maybe_fsync()
        if self._active_segment.is_full():
            self._roll_new_segment()
        return msg.offset

    async def _maybe_fsync(self):
        now = time.monotonic()
        time_exceeded = (now - self._last_fsync_time) * 1000 >= self._config.fsync_interval_ms
        count_exceeded = self._pending_writes >= self._config.fsync_interval_messages
        if time_exceeded or count_exceeded:
            async with self._fsync_lock:
                if self._active_segment is not None:
                    self._active_segment.fsync()
                self._pending_writes = 0
                self._last_fsync_time = time.monotonic()

    async def read(self, offset: int, max_messages: int = 100) -> list[Message]:
        result = []
        for seg in self._segments:
            if seg.base_offset + seg.size < offset:
                continue
            messages = seg.read_messages()
            for msg in messages:
                if msg.offset >= offset and len(result) < max_messages:
                    result.append(msg)
                if len(result) >= max_messages:
                    return result
        return result

    @property
    def next_offset(self) -> int:
        return self._next_offset

    @property
    def segments(self) -> list[Segment]:
        return list(self._segments)

    def get_segments_before_offset(self, offset: int) -> list[Segment]:
        return [s for s in self._segments if s.base_offset + s.size <= offset]

    def delete_segments(self, segments: list[Segment]):
        for seg in segments:
            seg.close()
            if seg in self._segments:
                self._segments.remove(seg)
            seg.path.unlink(missing_ok=True)

    async def close(self):
        if self._active_segment is not None:
            self._active_segment.fsync()
            self._active_segment.close()
        for seg in self._segments:
            seg.close()
        self._segments.clear()
        self._active_segment = None
