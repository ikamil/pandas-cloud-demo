"""
Abstract base for distributing work across multiple parallel operator instances.

When an Airflow DAG runs multiple instances of the same operator in parallel
(e.g., processing files in batches), this base class handles partitioning
a list of items evenly across workers.

Each worker gets a subset: worker 0 of 3 gets items [0,3,6,...],
worker 1 of 3 gets items [1,4,7,...], etc.
"""
from airflow.models.baseoperator import BaseOperator
from airflow.utils.decorators import apply_defaults


class WorkerOperator(BaseOperator):
    """Base class for operators that partition work across workers.

    Subclasses set worker_index and workers_total either as constructor
    arguments or via Airflow XCom, then call get_items() to get their share.
    """

    @apply_defaults
    def __init__(self, worker_index=0, workers_total=1, *args, **kwargs):
        super().__init__(*args, **kwargs)
        self.worker_index = worker_index
        self.workers_total = workers_total

    def get_items(self, items: list) -> list:
        """Return this worker's share of items using round-robin partitioning."""
        if self.workers_total <= 1:
            return items
        return [
            item
            for i, item in enumerate(items)
            if i % self.workers_total == self.worker_index
        ]
