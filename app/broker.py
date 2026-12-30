"""The only file that knows which message broker is used.

The rest of the project needs three things from a broker: publish, poll and ack or rewind.
To support RabbitMQ or IBM MQ, write another class with these methods. Nothing else changes.
"""
from dataclasses import dataclass, field
from typing import Protocol


@dataclass(frozen=True)
class Message:
    topic: str
    key: str
    value: bytes
    headers: dict[str, str]
    position: str                       # unique per message, for example "orders/0/17@1798000000000"
    raw: object = field(default=None, compare=False, repr=False)


class Subscription(Protocol):
    def poll(self, timeout: float) -> Message | None: ...
    def ack(self, message: Message) -> None: ...      # finished: do not deliver it again
    def rewind(self, message: Message) -> None: ...   # not finished: deliver it again
    def close(self) -> None: ...


class Broker(Protocol):
    def publish(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None: ...
    def subscribe(self, topic: str, group: str) -> Subscription: ...


class KafkaBroker:
    def __init__(self, servers: str, **consumer_options):
        from confluent_kafka import Producer
        self.servers, self.consumer_options = servers, consumer_options
        # acks=all and idempotence: no silent loss, and no duplicates from the client's own retries.
        self.producer = Producer({"bootstrap.servers": servers, "acks": "all", "enable.idempotence": True,
                                  "message.timeout.ms": 15000})

    def create_topics(self, names: list[str]) -> None:
        from confluent_kafka import KafkaError, KafkaException
        from confluent_kafka.admin import AdminClient, NewTopic
        admin = AdminClient({"bootstrap.servers": self.servers})
        for name, done in admin.create_topics([NewTopic(n, num_partitions=3, replication_factor=1) for n in names]).items():
            try:
                done.result(15)
            except KafkaException as e:
                if e.args[0].code() != KafkaError.TOPIC_ALREADY_EXISTS:
                    raise RuntimeError(f"Could not create topic {name}: {e}") from e

    def publish(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        """Return only when Kafka has confirmed the message."""
        result = []
        self.producer.produce(topic, value=value, key=key, headers=[(k, v.encode()) for k, v in headers.items()],
                              on_delivery=lambda error, _: result.append(error))
        self.producer.flush(20)
        if not result or result[0] is not None:
            raise ConnectionError(f"Kafka did not confirm the message: {result[0] if result else 'timeout'}")

    def subscribe(self, topic: str, group: str) -> "KafkaSubscription":
        from confluent_kafka import Consumer
        consumer = Consumer({"bootstrap.servers": self.servers, "group.id": group, "enable.auto.commit": False,
                             "auto.offset.reset": "earliest", **self.consumer_options})
        consumer.subscribe([topic])
        return KafkaSubscription(consumer)


class KafkaSubscription:
    def __init__(self, consumer):
        self.consumer = consumer

    def poll(self, timeout: float) -> Message | None:
        from confluent_kafka import KafkaError
        m = self.consumer.poll(timeout)
        if m is None:
            return None
        if m.error():
            if m.error().code() == KafkaError.UNKNOWN_TOPIC_OR_PART or m.error().retriable():
                return None
            raise ConnectionError(str(m.error()))
        return Message(m.topic(), (m.key() or b"").decode("utf-8", "replace"), m.value() or b"",
                       {k: (v or b"").decode("utf-8", "replace") for k, v in m.headers() or []},
                       # The timestamp keeps this unique after a topic is deleted and its offsets start at 0 again.
                       f"{m.topic()}/{m.partition()}/{m.offset()}@{m.timestamp()[1]}", m)

    def ack(self, message: Message) -> None:
        from confluent_kafka import TopicPartition
        m = message.raw
        self.consumer.commit(offsets=[TopicPartition(m.topic(), m.partition(), m.offset() + 1)], asynchronous=False)

    def rewind(self, message: Message) -> None:
        # Without this, the next successful ack would also skip the message that failed.
        from confluent_kafka import TopicPartition
        m = message.raw
        self.consumer.seek(TopicPartition(m.topic(), m.partition(), m.offset()))

    def close(self) -> None:
        self.consumer.close()


class MemoryBroker:
    """A broker in memory, for fast tests and for trying the project without Kafka."""

    def __init__(self):
        self.topics: dict[str, list[Message]] = {}
        self.done: dict[tuple[str, str], int] = {}

    def create_topics(self, names: list[str]) -> None:
        pass

    def publish(self, topic: str, key: str, value: bytes, headers: dict[str, str]) -> None:
        log = self.topics.setdefault(topic, [])
        log.append(Message(topic, key, value, dict(headers), f"{topic}/0/{len(log)}"))

    def subscribe(self, topic: str, group: str) -> "MemorySubscription":
        return MemorySubscription(self, topic, group)


class MemorySubscription:
    def __init__(self, broker: MemoryBroker, topic: str, group: str):
        self.broker, self.topic, self.id = broker, topic, (topic, group)
        self.next = broker.done.get(self.id, 0)

    def poll(self, timeout: float) -> Message | None:
        log = self.broker.topics.get(self.topic, [])
        if self.next >= len(log):
            if timeout:
                import time
                time.sleep(min(timeout, 0.05))
            return None
        self.next += 1
        return log[self.next - 1]

    def ack(self, message: Message) -> None:
        self.broker.done[self.id] = int(message.position.rsplit("/", 1)[1]) + 1

    def rewind(self, message: Message) -> None:
        self.next = int(message.position.rsplit("/", 1)[1])

    def close(self) -> None:
        pass
