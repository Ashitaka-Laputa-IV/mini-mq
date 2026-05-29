import json
import os
import asyncio
from pathlib import Path
from typing import Dict, Optional


class OffsetStore:
    def __init__(self, queue_name: str, data_dir: Path):
        self._path = data_dir / queue_name / "offsets.json"
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._offsets: Dict[str, int] = {}
        self._lock = asyncio.Lock()
        self._dirty = False
        self._load()

    def _load(self):
        if self._path.exists():
            try:
                data = json.loads(self._path.read_text(encoding="utf-8"))
                self._offsets = {k: int(v) for k, v in data.items()}
            except (json.JSONDecodeError, ValueError):
                self._offsets = {}

    def _save(self):
        tmp_path = self._path.with_suffix(".tmp")
        tmp_path.write_text(
            json.dumps(self._offsets, indent=2), encoding="utf-8"
        )
        tmp_path.replace(self._path)
        self._dirty = False

    async def commit(self, group_id: str, offset: int):
        async with self._lock:
            current = self._offsets.get(group_id, -1)
            if offset > current:
                self._offsets[group_id] = offset
                self._save()

    async def get(self, group_id: str) -> Optional[int]:
        async with self._lock:
            return self._offsets.get(group_id)

    async def get_all(self) -> Dict[str, int]:
        async with self._lock:
            return dict(self._offsets)

    async def remove_group(self, group_id: str):
        async with self._lock:
            if group_id in self._offsets:
                del self._offsets[group_id]
                self._save()

    async def close(self):
        async with self._lock:
            if self._dirty:
                self._save()
