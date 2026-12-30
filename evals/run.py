"""Measure how often the assistant finds the right runbook. Add --tune to compare thresholds on the tuning half."""
import json
import sys
from pathlib import Path

from app import settings
from app.main import build_assistant

CASES = json.loads((Path(__file__).parent / "cases.json").read_text(encoding="utf-8"))


def right(found: str | None, expected: str | None) -> bool:
    return found == expected


def tune(assistant) -> None:
    cases = [c for c in CASES if c["set"] == "tune"]
    tops = [(assistant.knowledge.search(c["error"], 1)[0], c["runbook"]) for c in cases]
    for step in range(0, 100, 2):
        limit = step / 100
        score = sum(right(h.runbook.id if h.score >= limit else None, want) for h, want in tops)
        print(f"threshold {limit:.2f}: {score} of {len(cases)}")


def report(assistant) -> None:
    cases = [c for c in CASES if c["set"] == "report"]
    known, unknown = [c for c in cases if c["runbook"]], [c for c in cases if not c["runbook"]]
    top3 = sum(c["runbook"] in [h.runbook.id for h in assistant.knowledge.search(c["error"], 3)] for c in known)
    misses, first = [], 0
    for c in cases:
        found = assistant.diagnose(c["error"], b"{}")
        if right(found["runbook"], c["runbook"]):
            first += bool(c["runbook"])
        else:
            misses.append((c["error"], c["runbook"], found["runbook"]))
    refused = len(unknown) - sum(m[1] is None for m in misses)
    print(f"Search: {settings.get('EMBEDDER', 'local')}. AI model: {assistant.model.model if assistant.model else 'none'}")
    print(f"Right runbook chosen:           {first} of {len(known)}")
    print(f"Right runbook in the top three: {top3} of {len(known)}")
    print(f"Unknown errors left to a person: {refused} of {len(unknown)}")
    for error, want, got in misses:
        print(f"  missed: {error} (expected {want or 'no runbook'}, got {got or 'no runbook'})")


if __name__ == "__main__":
    settings.load_env()
    (tune if "--tune" in sys.argv else report)(build_assistant())
