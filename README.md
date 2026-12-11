# Order Pipeline

A generator-based CSV processor in Python. It reads a large file lazily,
validates each row, counts and reasons about rejects, delivers good rows
in batches, and retries temporary failures with a decorator.

## Run
    python main.py

## Test
    python -m pip install pytest
    python -m pytest -v

## Files
- `pipeline.py`: generators, retry decorator, stats
- `main.py`: demo runner
- `test_pipeline.py`: 9 pytest tests
- `orders.csv`: sample data