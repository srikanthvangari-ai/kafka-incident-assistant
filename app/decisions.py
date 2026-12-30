"""What happens when a person decides. This is the only code that sends a message back to Kafka."""
from app.assistant import ACTIONS, apply_patch
from app.broker import Broker
from app.orders import ORDERS
from app.store import Store

RESULT = {"replay": "replayed", "patch_and_replay": "replayed", "discard": "discarded", "escalate": "escalated"}


def decide(number: int, action: str, patch: dict, store: Store, broker: Broker) -> str:
    incident = store.incident(number)
    if incident is None:
        raise LookupError("No such incident")
    if action not in ACTIONS:
        raise ValueError("Unknown action")
    payload = apply_patch(incident["payload"], patch) if action == "patch_and_replay" else incident["payload"]
    decision = {"action": action, "patch": patch if action == "patch_and_replay" else {}}
    if not store.move(number, "open", "sending", decision):
        raise RuntimeError("Someone already decided this incident")
    if action in ("replay", "patch_and_replay"):
        attempt = incident["headers"].get("attempt", "1")
        try:
            broker.publish(ORDERS, incident["key"], payload,
                           {"attempt": str(int(attempt) + 1 if attempt.isdigit() else 2)})
        except Exception:
            # Kafka may still have received it. Trying again is safe, because the ERP books each order only once.
            store.move(number, "sending", "open")
            raise
    store.move(number, "sending", RESULT[action], decision)
    return RESULT[action]
