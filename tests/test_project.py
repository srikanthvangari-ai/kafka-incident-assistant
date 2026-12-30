import json
import threading
import time

import httpx
import pytest
from fastapi.testclient import TestClient

from app import samples
from app.assistant import Assistant, ChatModel, apply_patch, handle_dead_letter, mask, safe_order
from app.decisions import decide
from app.orders import DEAD_LETTERS, ORDERS, DemoErp, handle_order
from app.web import build_web
from app.worker import run_worker


def run_all(broker, store, assistant, erp):
    """Handle everything that is waiting, in one thread."""
    for topic, handle in ((ORDERS, lambda m: handle_order(m, broker, erp)),
                          (DEAD_LETTERS, lambda m: handle_dead_letter(m, assistant, store))):
        sub = broker.subscribe(topic, "test")
        while m := sub.poll(0):
            handle(m)
            sub.ack(m)


@pytest.fixture
def system(memory, store, books):
    erp, assistant = DemoErp(store, samples.first_call_fails()), Assistant(books)
    def send(*messages):
        for key, value in messages:
            memory.publish(ORDERS, key, value, {})
        run_all(memory, store, assistant, erp)
        return {i["key"]: i for i in store.incidents()}
    return send


# ---- the whole flow ----
def test_samples_end_with_the_right_diagnosis(system, store):
    found = system(*samples.orders())
    assert store.booked() == ["O-1001", "O-1002", "O-1003"]
    assert {k: v["diagnosis"]["runbook"] for k, v in found.items()} == {
        "O-1004": "RB-01", "O-1005": "RB-02", "O-1006": "RB-03", "O-1007": "RB-10", "O-1008": "RB-07",
        "O-1009": "RB-05", "O-1001": "RB-09", "O-1010": "RB-04", "O-1011": "RB-08"}


def test_correction_form_starts_on_the_right_field(system):
    found = system(*samples.orders())
    assert [found[k]["diagnosis"]["field"] for k in ("O-1004", "O-1005", "O-1006", "O-1010", "O-1009")] == \
        ["delivery_date", "currency", "country", "quantity", ""]


def test_kafka_positions_carry_a_timestamp(kafka):
    topic = f"position-{time.time_ns()}"
    kafka.create_topics([topic])
    kafka.publish(topic, "k", b"x", {})
    seen = []
    run_until(kafka, topic, f"g-{topic}", lambda m: seen.append(m.position), lambda: seen)
    assert int(seen[0].split("@")[1]) > 1_600_000_000_000


def test_replay_and_correction_book_the_order(system, store, memory):
    found = system(*samples.orders())
    assert decide(found["O-1009"]["id"], "replay", {}, store, memory) == "replayed"
    assert decide(found["O-1004"]["id"], "patch_and_replay", {"delivery_date": "2027-02-15"}, store, memory) == "replayed"
    system()
    assert {"O-1004", "O-1009"} <= set(store.booked())
    assert memory.topics[ORDERS][-1].headers["attempt"] == "2"


def test_discard_and_escalate_send_nothing(system, store, memory):
    found = system(*samples.orders())
    before = len(memory.topics[ORDERS])
    decide(found["O-1001"]["id"], "discard", {}, store, memory)
    decide(found["O-1008"]["id"], "escalate", {}, store, memory)
    assert len(memory.topics[ORDERS]) == before


# ---- nothing lost, nothing booked twice ----
def test_same_order_twice_is_booked_once_without_an_incident(system, store, order):
    assert system(("O-1", order()), ("O-1", order())) == {}
    assert store.booked() == ["O-1"]


def test_same_dead_letter_twice_gives_one_incident(memory, store, books):
    memory.publish(DEAD_LETTERS, "O-1", b"{}", {"error": "HTTP 503"})
    message = memory.topics[DEAD_LETTERS][0]
    for _ in range(2):
        handle_dead_letter(message, Assistant(books), store)
    assert len(store.incidents()) == 1


def test_only_one_of_two_decisions_wins(system, store, memory, order):
    number = system(("O-1", order(currency="EURO")))["O-1"]["id"]
    results = []
    def click():
        try:
            results.append(decide(number, "patch_and_replay", {"currency": "EUR"}, store, memory))
        except RuntimeError:
            results.append("too late")
    threads = [threading.Thread(target=click) for _ in range(6)]
    [t.start() for t in threads]; [t.join() for t in threads]
    assert sorted(results) == ["replayed"] + ["too late"] * 5
    assert len(memory.topics[ORDERS]) == 2


def test_incident_opens_again_when_kafka_is_down(system, store, memory, order, monkeypatch):
    number = system(("O-1", order(currency="EURO")))["O-1"]["id"]
    def down(*_): raise ConnectionError("down")
    monkeypatch.setattr(memory, "publish", down)
    with pytest.raises(ConnectionError):
        decide(number, "patch_and_replay", {"currency": "EUR"}, store, memory)
    assert store.incident(number)["status"] == "open"


def run_until(broker, topic, group, handle, finished):
    stop = threading.Event()
    t = threading.Thread(target=run_worker, args=(broker, topic, group, handle, stop, 0.05))
    t.start()
    end = time.time() + 60
    while not finished() and time.time() < end:
        time.sleep(0.05)
    stop.set(); t.join(20)
    assert finished()


@pytest.mark.parametrize("name", ["memory", "kafka"])
def test_a_message_that_fails_is_read_again_before_the_next_one(name, request):
    broker, topic, seen = request.getfixturevalue(name), f"rewind-{name}-{time.time_ns()}", []
    broker.create_topics([topic])
    for text in ("first", "second"):
        broker.publish(topic, "same-key", text.encode(), {})
    def handle(m):
        seen.append(m.value.decode())
        if len(seen) == 1:
            raise OSError("disk full")
    run_until(broker, topic, f"g-{topic}", handle, lambda: len(seen) >= 3)
    assert seen == ["first", "first", "second"]


# ---- the same flow through a Kafka connection ----
def test_full_flow_over_kafka(kafka, store, books, order):
    number = f"O-{time.time_ns()}"
    kafka.create_topics([ORDERS, DEAD_LETTERS])
    erp, assistant, stop = DemoErp(store), Assistant(books), threading.Event()
    jobs = [(ORDERS, lambda m: handle_order(m, kafka, erp)), (DEAD_LETTERS, lambda m: handle_dead_letter(m, assistant, store))]
    threads = [threading.Thread(target=run_worker, args=(kafka, t, f"{t}-{number}", h, stop, 0.1)) for t, h in jobs]
    [t.start() for t in threads]
    def wait(check):
        end = time.time() + 60
        while time.time() < end:
            if value := check():
                return value
            time.sleep(0.1)
        pytest.fail("Timed out")
    try:
        kafka.publish(ORDERS, number, order(number, country="UK", currency="GBP"), {})
        incident = wait(lambda: next((i for i in store.incidents() if i["key"] == number), None))
        assert incident["diagnosis"]["runbook"] == "RB-03"
        assert incident["position"].startswith(DEAD_LETTERS)
        decide(incident["id"], "patch_and_replay", {"country": "GB"}, store, kafka)
        wait(lambda: number in store.booked())
    finally:
        stop.set(); [t.join(20) for t in threads]


# ---- the AI model is checked, never trusted ----
class Model:
    def __init__(self, answer): self.answer, self.asked = answer, []
    def __call__(self, rules, question):
        self.asked.append(question)
        if isinstance(self.answer, Exception):
            raise self.answer
        return self.answer


ERROR = "ValueError: Date '15/02/2027' does not match format YYYY-MM-DD"


def test_good_ai_answer_is_used(books, order):
    model = Model({"runbook": "RB-01", "cause": "Local date style.", "action": "patch_and_replay", "patch": {"delivery_date": "2027-02-15"}})
    result = Assistant(books, model).diagnose(ERROR, order(delivery_date="15/02/2027"))
    assert result["by"] == "ai" and result["patch"] == {"delivery_date": "2027-02-15"}


@pytest.mark.parametrize("answer", [
    {"runbook": "RB-99", "action": "replay"},                                                          # invented runbook
    {"runbook": "RB-01", "action": "discard"},                                                         # wrong action
    {"runbook": "RB-01", "action": "patch_and_replay", "patch": {"unit_price": "0.01"}},               # field it may not touch
    {"runbook": "RB-01", "action": "patch_and_replay", "patch": {"delivery_date": "15.02.2027"}},      # fix that fails again
    {"runbook": "RB-01", "action": "patch_and_replay", "patch": "delivery_date"},                      # wrong type
    {"runbook": ["RB-01"]}, "text", httpx.ReadTimeout("slow"),
])
def test_bad_ai_answer_falls_back_to_search(books, order, answer):
    result = Assistant(books, Model(answer)).diagnose(ERROR, order(delivery_date="15/02/2027"))
    assert (result["by"], result["runbook"], result["patch"]) == ("search", "RB-01", {})
    assert "AI answer not used" in result["note"]


def test_personal_data_never_reaches_the_model(books, order):
    model = Model({"runbook": None})
    Assistant(books, model).diagnose(ERROR + " for test.person@example.com", order(delivery_date="15/02/2027"))
    Assistant(books, model).diagnose("JSONDecodeError unexpected end of input", b'{"contact_name": "Test Person"')
    assert len(model.asked) == 2
    for question in model.asked:
        assert "Test Person" not in question and "example.com" not in question


def test_unknown_error_goes_to_a_person_and_the_model_is_not_asked(books):
    model = Model({"runbook": "RB-05", "action": "replay"})
    result = Assistant(books, model).diagnose("zzz qqq", b"{}")
    assert result["action"] == "escalate" and model.asked == []


def test_third_failure_is_not_replayed_again(books):
    assert Assistant(books).diagnose("HTTP 503 Service Unavailable", b"{}", attempt=3)["action"] == "escalate"


def test_chat_model_request_and_reply():
    def service(request):
        body = json.loads(request.content)
        assert request.url.path == "/v1/chat/completions" and request.headers["authorization"] == "Bearer k"
        assert body["model"] == "m" and body["messages"][0]["role"] == "system"
        return httpx.Response(200, json={"choices": [{"message": {"content": '{"runbook": null}'}}]})
    http = httpx.Client(transport=httpx.MockTransport(service))
    assert ChatModel("http://ai.test/v1/", "m", "k", http)("rules", "question") == {"runbook": None}


def test_masking_keeps_dates_and_numbers():
    assert mask("call +41 79 123 45 67 or a.b@c.example on 2027-02-15, order 1234567890") == \
        "call [phone] or [email] on 2027-02-15, order 1234567890"


def test_patch_rules(order):
    assert json.loads(apply_patch(order(currency="EURO"), {"currency": "EUR"}))["currency"] == "EUR"
    for bad in ({}, {"order_id": "O-2"}, {"currency": "EURO"}, {"quantity": -1}, {"quantity": True}):
        with pytest.raises(ValueError):
            apply_patch(order(), bad)
    with pytest.raises(ValueError):
        apply_patch(b"not json", {"currency": "EUR"})
    assert safe_order(b"[1]") is None


# ---- the review page ----
def test_web_decisions(system, store, memory, order):
    number = system(("O-1", order(currency="EURO")))["O-1"]["id"]
    web, url, ok = TestClient(build_web(store, memory)), f"/api/incidents/{number}/decision", {"X-Review": "1"}
    assert "Failed orders to review" in web.get("/").text
    assert web.get("/api/state").json()["incidents"][0]["order"]["contact_email"] == "[hidden]"
    good = {"action": "patch_and_replay", "patch": {"currency": "EUR"}}
    assert web.post(url, json=good).status_code == 403
    assert web.get("/", headers={"Host": "attacker.example"}).status_code == 400
    assert web.post(url, json={"action": "patch_and_replay", "patch": {"currency": "EURO"}}, headers=ok).status_code == 400
    assert web.post(url, json={"action": "delete"}, headers=ok).status_code == 400
    assert web.post("/api/incidents/99/decision", json=good, headers=ok).status_code == 404
    assert web.post(url, json=good, headers=ok).json() == {"status": "replayed"}
    assert web.post(url, json=good, headers=ok).status_code == 409
