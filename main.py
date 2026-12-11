from pathlib import Path
from pipeline import process


def sink(batch):
    print("sink received:", batch)


stats = process(Path("orders.csv"), sink, batch_size=2)
print(stats)