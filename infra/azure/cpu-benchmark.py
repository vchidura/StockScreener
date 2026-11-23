#!/usr/bin/env python3
import hashlib
import json
import time


def run() -> float:
    started = time.perf_counter()
    documents = [
        {
            "s": "O:SPY261120C00%05d" % index,
            "p": index * 0.01,
            "q": index % 97,
            "t": 1700000000000 + index,
        }
        for index in range(200000)
    ]
    serialized = json.dumps(documents)
    decoded = json.loads(serialized)
    aggregates: dict[str, float] = {}
    for row in decoded:
        key = row["s"][:9]
        aggregates[key] = aggregates.get(key, 0.0) + row["p"] * row["q"]
    hashlib.sha256(serialized.encode()).hexdigest()
    return time.perf_counter() - started


print(f"best_of_5_s={min(run() for _ in range(5)):.3f}")
