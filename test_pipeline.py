import pytest
from pipeline import (TransientError, ValidationError, Stats, retry, parse,
                      clean, batched, read_rows, process)

CSV = """order_id,customer,amount
1,Asha,250.00
2,Bala,abc
3,Chitra,310.50
4,Dev,-5
5,Esha,99.99
"""


def test_parse_good_row():
    assert parse({"order_id": "7", "customer": " Asha ", "amount": "10.456"}) == \
        {"order_id": 7, "customer": "Asha", "amount": 10.46}


def test_parse_bad_amount_raises():
    with pytest.raises(ValidationError):
        parse({"order_id": "1", "customer": "x", "amount": "abc"})


def test_clean_counts_and_reasons():
    rows = [
        {"order_id": "1", "customer": "a", "amount": "10"},
        {"order_id": "2", "customer": "b", "amount": "abc"},
        {"order_id": "3", "customer": "c", "amount": "-5"},
    ]
    stats = Stats()
    good = list(clean(rows, stats))
    assert len(good) == 1
    assert stats.read == 3 and stats.good == 1 and stats.rejected == 2
    assert stats.reasons == {"missing field or bad number": 1,
                             "amount must be positive": 1}


def test_generators_are_lazy():
    pulled = []

    def source():
        for i in range(100):
            pulled.append(i)
            yield {"order_id": str(i), "customer": "a", "amount": "1"}

    first = next(iter(clean(source(), Stats())))
    assert first["order_id"] == 0
    assert len(pulled) == 1


def test_batched_sizes():
    assert [len(b) for b in batched(range(5), 2)] == [2, 2, 1]


def test_retry_succeeds_after_failures():
    calls = {"n": 0}

    @retry(times=3, delay=0)
    def flaky():
        calls["n"] += 1
        if calls["n"] < 3:
            raise TransientError("timeout")
        return "ok"

    assert flaky() == "ok" and calls["n"] == 3


def test_retry_gives_up_and_raises():
    @retry(times=2, delay=0)
    def always_fails():
        raise TransientError("down")

    with pytest.raises(TransientError):
        always_fails()


def test_retry_does_not_catch_other_errors():
    calls = {"n": 0}

    @retry(times=3, delay=0)
    def bug():
        calls["n"] += 1
        raise KeyError("oops")

    with pytest.raises(KeyError):
        bug()
    assert calls["n"] == 1


def test_process_end_to_end(tmp_path):
    f = tmp_path / "orders.csv"
    f.write_text(CSV)
    batches = []
    stats = process(f, batches.append, batch_size=2)
    assert [len(b) for b in batches] == [2, 1]
    assert stats.read == 5 and stats.good == 3 and stats.rejected == 2