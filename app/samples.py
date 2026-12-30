"""Made-up orders: three good ones and nine that fail in different ways."""
import json

GOOD = {"customer_id": "C-100", "country": "CH", "currency": "CHF", "quantity": 5, "unit_price": "12.50",
        "delivery_date": "2027-02-15", "contact_name": "Test Person", "contact_email": "test.person@example.com"}


def orders() -> list[tuple[str, bytes]]:
    changes = [
        ("O-1001", {}), ("O-1002", {"customer_id": "C-101", "country": "NL", "currency": "EUR"}), ("O-1003", {"quantity": 2}),
        ("O-1004", {"delivery_date": "15/02/2027"}), ("O-1005", {"currency": "EURO", "country": "DE"}),
        ("O-1006", {"country": "UK", "currency": "GBP"}), ("O-1007", {"quantity": -3}), ("O-1008", {"customer_id": "C-999"}),
        ("O-1009", {}), ("O-1001", {"quantity": 50}),
    ]
    result = [(number, json.dumps({"order_id": number, **GOOD, **change}).encode()) for number, change in changes]
    old_format = {"order_id": "O-1010", **GOOD, "qty": 7}
    del old_format["quantity"]
    result.append(("O-1010", json.dumps(old_format).encode()))
    result.append(("O-1011", b'{"order_id": "O-1011", "customer_id": "C-1'))
    return result


def first_call_fails() -> dict[str, Exception]:
    return {"O-1009": ConnectionError("503 Service Unavailable from erp-orders")}
