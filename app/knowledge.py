"""The search half of RAG: turn runbooks into vectors, store them in Qdrant and find the closest ones to an error."""
import hashlib
import re
from dataclasses import dataclass
from pathlib import Path

import numpy as np
from qdrant_client import QdrantClient, models


@dataclass(frozen=True)
class Runbook:
    id: str
    title: str
    action: str
    text: str
    field: str = ""      # the field that a correction usually changes


@dataclass(frozen=True)
class Hit:
    runbook: Runbook
    score: float


def load_runbooks(folder: Path) -> list[Runbook]:
    books = []
    for path in sorted(folder.glob("*.md")):
        _, head, body = path.read_text(encoding="utf-8").split("---", 2)
        fields = dict(line.split(": ", 1) for line in head.strip().splitlines())
        books.append(Runbook(fields["id"], fields["title"], fields["action"], body.strip(), fields.get("field", "")))
    return books


class LocalEmbedder:
    """Vectors from words and word parts. No download, but it only matches wording, not meaning."""
    threshold = 0.08   # chosen on the "tune" half of evals/cases.json

    def __init__(self, size: int = 4096):
        self.size, self.weight = size, np.ones(size)

    def _count(self, text: str) -> np.ndarray:
        text = re.sub(r"([a-z])([A-Z])", r"\1 \2", text).lower()
        vector = np.zeros(self.size)
        for word in re.findall(r"[a-z]{2,}|\d{3,}", text):
            for part in [word] + [f"#{word[i:i + 4]}" for i in range(len(word) - 3)]:
                slot = int.from_bytes(hashlib.blake2b(part.encode(), digest_size=4).digest(), "big") % self.size
                vector[slot] += 1.0 if part == word else 0.4
        return np.log1p(vector)

    def _finish(self, vector: np.ndarray) -> list[float]:
        vector = vector * self.weight
        return (vector / (np.linalg.norm(vector) or 1)).tolist()

    def documents(self, texts: list[str]) -> list[list[float]]:
        counts = [self._count(t) for t in texts]
        seen = sum((c > 0).astype(float) for c in counts)
        self.weight = np.log((1 + len(texts)) / (1 + seen)) + 0.1   # rare words count more than common ones
        return [self._finish(c) for c in counts]

    def query(self, text: str) -> list[float]:
        return self._finish(self._count(text))


class FastEmbedder:
    """Vectors from a small language model that runs on a normal CPU. It is downloaded once."""
    threshold = 0.55   # starting value, not measured yet: run python -m evals.run --tune

    def __init__(self, model: str = "BAAI/bge-small-en-v1.5"):
        from fastembed import TextEmbedding
        self.model = TextEmbedding(model)

    def documents(self, texts: list[str]) -> list[list[float]]:
        return [v.tolist() for v in self.model.embed(texts)]

    def query(self, text: str) -> list[float]:
        return next(iter(self.model.query_embed(text))).tolist()


class KnowledgeBase:
    def __init__(self, runbooks: list[Runbook], embedder, client: QdrantClient | None = None):
        self.runbooks, self.embedder = {b.id: b for b in runbooks}, embedder
        self.client = client or QdrantClient(":memory:")   # pass QdrantClient(url=...) to use a server
        vectors = embedder.documents([f"{b.title}\n{b.text}" for b in runbooks])
        if self.client.collection_exists("runbooks"):
            self.client.delete_collection("runbooks")
        self.client.create_collection("runbooks", vectors_config=models.VectorParams(
            size=len(vectors[0]), distance=models.Distance.COSINE))
        self.client.upsert("runbooks", [models.PointStruct(id=i, vector=v, payload={"runbook": b.id})
                                        for i, (b, v) in enumerate(zip(runbooks, vectors))])

    def search(self, error: str, limit: int = 3) -> list[Hit]:
        points = self.client.query_points("runbooks", query=self.embedder.query(error), limit=limit).points
        return [Hit(self.runbooks[p.payload["runbook"]], p.score) for p in points]


def build(folder: Path, embedder: str) -> KnowledgeBase:
    choices = {"local": LocalEmbedder, "fastembed": FastEmbedder}
    if embedder not in choices:
        raise ValueError("EMBEDDER must be local or fastembed")
    return KnowledgeBase(load_runbooks(folder), choices[embedder]())
