from __future__ import annotations

import os
from concurrent.futures import ThreadPoolExecutor
from typing import Callable, Iterable


def safe_worker_count(configured: int, database_connection_limit: int = 8) -> int:
    cpu_workers = max(1, os.cpu_count() or 1)
    conservative = max(1, min(configured, cpu_workers, database_connection_limit))
    return conservative


def execute_parallel(
    items: Iterable,
    operation: Callable,
    *,
    workers: int,
) -> list:
    items = list(items)
    if not items:
        return []
    with ThreadPoolExecutor(
        max_workers=safe_worker_count(workers)
    ) as executor:
        return list(executor.map(operation, items))
