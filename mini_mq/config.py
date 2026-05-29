from dataclasses import dataclass, field
from pathlib import Path
from enum import Enum


class DeliverySemantics(Enum):
    AT_LEAST_ONCE = "at_least_once"
    AT_MOST_ONCE = "at_most_once"


class ProducerAckMode(Enum):
    SYNC = "sync"
    ASYNC = "async"


@dataclass
class StorageConfig:
    data_dir: Path = field(default_factory=lambda: Path("data"))
    segment_max_bytes: int = 64 * 1024 * 1024
    fsync_interval_messages: int = 100
    fsync_interval_ms: int = 1000


@dataclass
class RetentionConfig:
    max_age_seconds: int = 7 * 24 * 3600
    max_size_bytes: int = 1024 * 1024 * 1024
    cleanup_interval_seconds: int = 60


@dataclass
class ConsumerGroupConfig:
    ack_timeout_seconds: int = 30
    max_retries: int = 3
    dead_letter_queue_suffix: str = ".dlq"


@dataclass
class NetworkConfig:
    host: str = "0.0.0.0"
    port: int = 8765


@dataclass
class BrokerConfig:
    storage: StorageConfig = field(default_factory=StorageConfig)
    retention: RetentionConfig = field(default_factory=RetentionConfig)
    consumer_group: ConsumerGroupConfig = field(default_factory=ConsumerGroupConfig)
    network: NetworkConfig = field(default_factory=NetworkConfig)
