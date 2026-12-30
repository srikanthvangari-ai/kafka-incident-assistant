"""Read one topic forever. A message is acknowledged only after it was handled."""
import logging
import threading
from typing import Callable

from app.broker import Broker, Message

log = logging.getLogger("worker")


def run_worker(broker: Broker, topic: str, group: str, handle: Callable[[Message], object], stop: threading.Event,
               pause: float = 2.0) -> None:
    subscription = broker.subscribe(topic, group)
    try:
        while not stop.is_set():
            message = None
            try:
                message = subscription.poll(0.5)
                if message:
                    handle(message)
                    subscription.ack(message)
            except Exception as e:
                log.warning("%s: %s. Trying again.", message.position if message else topic, e)
                if message:
                    subscription.rewind(message)
                stop.wait(pause)
    finally:
        subscription.close()
