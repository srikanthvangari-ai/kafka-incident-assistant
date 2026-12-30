"""The review page. It is for one person on their own computer, so it has no sign-in and only accepts local requests."""
import json

from fastapi import FastAPI, Header, HTTPException
from fastapi.middleware.trustedhost import TrustedHostMiddleware
from fastapi.responses import FileResponse
from pydantic import BaseModel

from app.assistant import safe_order
from app.broker import Broker
from app.decisions import decide
from app.settings import ROOT
from app.store import Store


class Decision(BaseModel):
    action: str
    patch: dict[str, str | int] = {}


def build_web(store: Store, broker: Broker) -> FastAPI:
    app = FastAPI(title="Kafka incident assistant", docs_url=None, redoc_url=None)
    app.add_middleware(TrustedHostMiddleware, allowed_hosts=["127.0.0.1", "localhost", "testserver"])

    @app.get("/")
    def page() -> FileResponse:
        return FileResponse(ROOT / "app" / "page.html")

    @app.get("/api/state")
    def state() -> dict:
        return {"booked": store.booked(), "incidents": [
            {"id": i["id"], "key": i["key"], "status": i["status"], "decision": i["decision"], "diagnosis": i["diagnosis"],
             "error": i["headers"].get("error", ""), "attempt": i["headers"].get("attempt", "1"),
             "order": safe_order(i["payload"])} for i in store.incidents()]}

    @app.post("/api/incidents/{number}/decision")
    def decision(number: int, body: Decision, x_review: str = Header("")) -> dict:
        # Another website cannot add this header without permission, so it cannot approve anything in your name.
        if x_review != "1":
            raise HTTPException(403, "Use the review page")
        try:
            return {"status": decide(number, body.action, body.patch, store, broker)}
        except LookupError as e:
            raise HTTPException(404, str(e))
        except ValueError as e:
            raise HTTPException(400, str(e))
        except ConnectionError:
            raise HTTPException(503, "Kafka did not answer. Nothing was decided, so you can try again.")
        except RuntimeError as e:
            raise HTTPException(409, str(e))

    return app
