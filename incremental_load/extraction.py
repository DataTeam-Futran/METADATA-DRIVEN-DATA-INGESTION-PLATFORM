from __future__ import annotations

from collections.abc import Iterator
from typing import Any


class IncrementalExtraction:
    def __init__(self, batch_size: int = 1000) -> None:
        if batch_size <= 0:
            raise ValueError("batch_size must be greater than zero.")
        self.batch_size = batch_size

    def read(self, connector, query: str) -> Iterator[list[tuple[Any, ...]]]:
        yield from connector.read_batches(query=query, batch_size=self.batch_size)
