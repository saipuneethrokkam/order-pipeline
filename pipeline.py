"""Generator-based file processing with a retry decorator."""
import csv
import functools
import logging
import time
from dataclasses import dataclass, field
from itertools import islice
from pathlib import Path
from typing import Iterable, Iterator

log = logging.getLogger("pipeline")


class TransientError(Exception):
    """A failure worth retrying, such as a network timeout."""


class ValidationError(ValueError):
    """A row that can never be valid; do not retry."""


@dataclass
class Stats:
    read: int = 0
    good: int = 0
    rejected: int = 0
    reasons: dict = field(default_factory=dict)


def read_rows(path: Path) -> Iterator[dict]:
    """Yield one dict per CSV row; the file is read lazily."""
    with path.open(newline="", encoding="utf-8") as f:
        yield from csv.DictReader(f)


def parse(row: dict) -> dict:
    try:
        return {"order_id": int(row["order_id"]),
                "customer": row["customer"].strip(),
                "amount": round(float(row["amount"]), 2)}
    except (KeyError, ValueError):
        raise ValidationError("missing field or bad number") from None


def clean(rows: Iterable[dict], stats: Stats) -> Iterator[dict]:
    for row in rows:
        stats.read += 1
        try:
            rec = parse(row)
            if rec["amount"] <= 0:
                raise ValidationError("amount must be positive")
        except ValidationError as exc:
            stats.rejected += 1
            stats.reasons[str(exc)] = stats.reasons.get(str(exc), 0) + 1
            continue
        stats.good += 1
        yield rec


def batched(items: Iterable, size: int) -> Iterator[list]:
    it = iter(items)
    while batch := list(islice(it, size)):
        yield batch


def process(path: Path, sink, batch_size=2) -> Stats:
    stats = Stats()
    for batch in batched(clean(read_rows(path), stats), batch_size):
        sink(batch)
    return stats


def retry(times=3, delay=0.0, backoff=2.0, on=(TransientError,)):
    def decorator(fn):
        @functools.wraps(fn)
        def wrapper(*args, **kwargs):
            wait = delay
            for attempt in range(1, times + 1):
                try:
                    return fn(*args, **kwargs)
                except on as exc:
                    if attempt == times:
                        raise
                    log.warning("%s failed (%s); retry %d of %d in %.1fs",
                                fn.__name__, exc, attempt, times - 1, wait)
                    time.sleep(wait)
                    wait *= backoff
        return wrapper
    return decorator