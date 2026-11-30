"""Embedding neighbours for the funder matcher: databricks-qwen3-embedding-0-6b (the works vectors' endpoint), first 512 of its
1,024 dimensions renormalised (the bake-off's M3), cosine nearest names in memory on the driver."""
import numpy as np

EMBED_ENDPOINT = "databricks-qwen3-embedding-0-6b"
DIMS = 512


def embed_sql(view, key_col="k", text_col="t"):
    """Embeddings of a view's texts; one ai_query call per row, failed rows dropped (they are retried on the next run)."""
    return (f"SELECT {key_col} k, slice(r.result, 1, {DIMS}) e FROM (SELECT /*+ REPARTITION(16) */ {key_col}, "
            f"ai_query('{EMBED_ENDPOINT}', {text_col}, failOnError => false) r FROM {view}) WHERE r.errorMessage IS NULL AND r.result IS NOT NULL")


def unit(rows):
    m = np.asarray(rows, dtype=np.float32)
    if m.ndim == 1:
        m = m[None, :]
    return m / (np.linalg.norm(m, axis=1, keepdims=True) + 1e-9)


class Dense:
    """keys: name texts (lower-case raw names), owners: {text: {funder_id}}, vectors: one row per text."""

    def __init__(self, texts, vectors, owners):
        self.texts = list(texts)
        self.V = unit(vectors) if len(self.texts) else np.zeros((0, DIMS), dtype=np.float32)
        self.owners = owners

    def topk(self, q, k=10, scan=60):
        """Funder ids in rank order, best name per funder, for one query vector."""
        if q is None or not len(self.texts):
            return []
        s = self.V @ unit(q)[0]
        n = min(scan, len(s) - 1) if len(s) > 1 else 0
        idx = np.argpartition(-s, n)[:n + 1] if n else np.array([int(np.argmax(s))])
        idx = idx[np.argsort(-s[idx])]
        out, seen = [], set()
        for i in idx:
            for f in sorted(self.owners.get(self.texts[i], ())):
                if f not in seen:
                    seen.add(f)
                    out.append(f)
            if len(out) >= k:
                break
        return out[:k]
