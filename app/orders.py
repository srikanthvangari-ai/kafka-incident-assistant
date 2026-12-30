"""The integration being watched: it reads orders from Kafka, checks them and books them in an ERP.

An order that cannot be booked goes to the dead letter topic with the error, so one bad order never blocks the rest.
"""
import json
from datetime import date

from app.broker import Broker, Message
from app.store import Store

ORDERS, DEAD_LETTERS = "orders", "orders.dead-letter"
COUNTRIES = {"CH", "NL", "DE", "LU", "BE", "FR", "GB", "PL", "US"}
CURRENCIES = {"CHF", "EUR", "GBP", "PLN", "USD"}


def validate(order: dict) -> None:
    """Raise an error that says what is wrong. Also used to dry-run a proposed fix."""
    if not isinstance(order, dict):
        raise ValueError("Order is not a JSON object")
    for name in ("order_id", "customer_id", "country", "currency", "quantity", "unit_price", "delivery_date"):
        if name not in order:
            raise KeyError(name)
    if order["country"] not in COUNTRIES:
        raise ValueError(f"Country '{order['country']}' is not an accepted ISO 3166 code")
    if order["currency"] not in CURRENCIES:
        raise ValueError(f"Currency '{order['currency']}' is not an accepted ISO 4217 code")
    if type(order["quantity"]) is not int or order["quantity"] <= 0:
        raise ValueError(f"Quantity must be a whole number greater than zero, got {order['quantity']}")
    if not isinstance(order["delivery_date"], str) or len(order["delivery_date"]) != 10:
        raise ValueError(f"Date '{order['delivery_date']}' does not match format YYYY-MM-DD")
    try:
        date.fromisoformat(order["delivery_date"])
    except ValueError:
        raise ValueError(f"Date '{order['delivery_date']}' does not match format YYYY-MM-DD") from None


class DemoErp:
    """Stands in for a real ERP. It fails on purpose for some orders, the first time only."""
    CUSTOMERS = {"C-100", "C-101", "C-102"}

    def __init__(self, store: Store, first_call_fails: dict[str, Exception] | None = None):
        self.store, self.faults = store, dict(first_call_fails or {})

    def book(self, order: dict) -> None:
        fault = self.faults.pop(order["order_id"], None)
        if fault:
            raise fault
        if order["customer_id"] not in self.CUSTOMERS:
            raise LookupError(f"404 customer {order['customer_id']} not found in ERP")
        self.store.book_order(order)


def handle_order(message: Message, broker: Broker, erp: DemoErp) -> bool:
    """Book the order, or move it to the dead letter topic. Returns True when it was booked."""
    try:
        order = json.loads(message.value)
        validate(order)
        erp.book(order)
        return True
    except Exception as e:
        text = f"Required field missing: {e}" if isinstance(e, KeyError) else str(e)
        # If this publish fails, the error leaves this function and the order is read again. Nothing is lost.
        broker.publish(DEAD_LETTERS, message.key, message.value, {
            **message.headers,
            "error": f"{type(e).__name__}: {text}"[:1000],
            "failed-position": message.position,
            "attempt": message.headers.get("attempt", "1"),
        })
        return False
