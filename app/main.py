"""Start here: python -m app.main serve | samples | demo"""
import logging
import sys
import tempfile
import threading
from pathlib import Path

from app import knowledge, samples, settings
from app.assistant import Assistant, ChatModel, handle_dead_letter
from app.broker import KafkaBroker, MemoryBroker
from app.orders import DEAD_LETTERS, ORDERS, DemoErp, handle_order
from app.store import Store
from app.web import build_web
from app.worker import run_worker


def build_assistant() -> Assistant:
    model = None
    if settings.get("LLM_URL") and settings.get("LLM_MODEL"):
        model = ChatModel(settings.get("LLM_URL"), settings.get("LLM_MODEL"), settings.get("LLM_API_KEY"))
    return Assistant(knowledge.build(settings.ROOT / "knowledge", settings.get("EMBEDDER", "local")), model)


def send_samples(broker) -> None:
    for key, value in samples.orders():
        broker.publish(ORDERS, key, value, {})


def start_workers(broker, store: Store, assistant: Assistant, stop: threading.Event) -> list[threading.Thread]:
    erp = DemoErp(store, samples.first_call_fails())
    jobs = [(ORDERS, "order-booking", lambda m: handle_order(m, broker, erp)),
            (DEAD_LETTERS, "incident-assistant", lambda m: handle_dead_letter(m, assistant, store))]
    threads = [threading.Thread(target=run_worker, args=(broker, *job, stop)) for job in jobs]
    for t in threads:
        t.start()
    return threads


def serve(broker, host: str, folder: Path) -> None:
    import uvicorn
    store, stop = Store(folder / "assistant.db"), threading.Event()
    assistant = build_assistant()
    print("AI model:", assistant.model.model if assistant.model else "none, showing the best search match")
    broker.create_topics([ORDERS, DEAD_LETTERS])
    threads = start_workers(broker, store, assistant, stop)
    print("Review page: http://127.0.0.1:8080")
    try:
        uvicorn.run(build_web(store, broker), host=host, port=8080, log_level="warning")
    finally:
        stop.set()
        for t in threads:
            t.join(15)


def main() -> None:
    logging.basicConfig(level=logging.WARNING, format="%(name)s %(message)s")
    settings.load_env()
    servers = settings.get("KAFKA_SERVERS", "127.0.0.1:9092")
    match sys.argv[1:]:
        case ["serve"]:
            serve(KafkaBroker(servers), settings.get("WEB_HOST", "127.0.0.1"), settings.ROOT / "var")
        case ["samples"]:
            broker = KafkaBroker(servers)
            broker.create_topics([ORDERS, DEAD_LETTERS])
            send_samples(broker)
            print(f"Sent {len(samples.orders())} orders")
        case ["demo"]:
            broker = MemoryBroker()
            send_samples(broker)
            with tempfile.TemporaryDirectory(ignore_cleanup_errors=True) as folder:   # every demo starts clean
                serve(broker, "127.0.0.1", Path(folder))
        case _:
            sys.exit("Usage: python -m app.main serve | samples | demo")


if __name__ == "__main__":
    main()
