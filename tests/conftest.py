import json
import os

import pytest

from app import knowledge, samples, settings
from app.broker import KafkaBroker, MemoryBroker
from app.store import Store


@pytest.fixture
def order():
    def make(number="O-1", **change):
        return json.dumps({"order_id": number, **samples.GOOD, **change}).encode()
    return make


@pytest.fixture
def store(tmp_path):
    return Store(tmp_path / "test.db")


@pytest.fixture
def memory():
    return MemoryBroker()


@pytest.fixture(scope="session")
def books():
    return knowledge.build(settings.ROOT / "knowledge", "local")


@pytest.fixture(scope="session")
def kafka():
    """A real Kafka when TEST_KAFKA is set. Otherwise the small test broker inside the Kafka client library."""
    if os.environ.get("TEST_KAFKA"):
        yield KafkaBroker(os.environ["TEST_KAFKA"])
        return
    from confluent_kafka import Producer
    mock = Producer({"bootstrap.servers": "unused", "test.mock.num.brokers": 1, "log_level": 0})
    server = next(iter(mock.list_topics(timeout=10).brokers.values()))
    broker = KafkaBroker(f"{server.host}:{server.port}", **{"session.timeout.ms": 6000, "heartbeat.interval.ms": 500})
    broker.create_topics = lambda names: None   # the test broker creates topics by itself
    yield broker
