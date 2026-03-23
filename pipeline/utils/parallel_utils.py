"""
Parallel processing utilities.

Provides multiprocessing and Dask-based parallelization for
data transformations that benefit from multi-core execution.
"""
import logging
from functools import partial
from multiprocessing.pool import Pool
from typing import Callable

import pandas as pd
from pandas import DataFrame

try:
    import dask
    import dask.dataframe as dd
    DASK_AVAILABLE = True
except ImportError:
    DASK_AVAILABLE = False


def parallelize_dataframe(
    df: DataFrame,
    func: Callable[[DataFrame], DataFrame],
    n_cores: int = 4,
) -> DataFrame:
    """Split a DataFrame across cores, apply func, and reassemble.

    Uses multiprocessing.Pool for CPU-bound transformations.
    Falls back to single-threaded if the DataFrame is small.
    """
    if len(df) < 1000:
        return func(df)

    df_split = [chunk for chunk in split_dataframe(df, n_cores)]
    with Pool(n_cores) as pool:
        results = pool.map(func, df_split)
    return pd.concat(results, ignore_index=True)


def split_dataframe(df: DataFrame, n_chunks: int):
    """Yield approximately equal chunks of a DataFrame."""
    chunk_size = max(1, len(df) // n_chunks)
    for i in range(0, len(df), chunk_size):
        yield df.iloc[i : i + chunk_size]


def dask_read_csv_parallel(s3_path: str, **kwargs) -> DataFrame:
    """Read a CSV from S3 using Dask for parallel decompression.

    Falls back to pandas if Dask is not installed.
    """
    if not DASK_AVAILABLE:
        logging.warning("Dask not available, falling back to pandas")
        return pd.read_csv(s3_path, **kwargs)

    ddf = dd.read_csv(s3_path, **kwargs)
    return ddf.compute()


class OperatorWithProfilers:
    """Mixin for operators that want execution profiling.

    When enabled, profiles CPU time, cache usage, and resource
    consumption, then uploads results to S3 for analysis.
    """

    def profile_execute(self, func, *args, s3_hook=None, profile_key=None, **kwargs):
        """Execute a function with optional profiling."""
        try:
            from dask.diagnostics import Profiler, CacheProfiler, ResourceProfiler

            with Profiler() as prof, ResourceProfiler() as rprof:
                result = func(*args, **kwargs)

            if s3_hook and profile_key:
                import json
                profile_data = {
                    "profiler": [str(r) for r in prof.results],
                    "resources": [str(r) for r in rprof.results],
                }
                s3_hook.load_string(
                    json.dumps(profile_data),
                    profile_key,
                    replace=True,
                )
            return result
        except ImportError:
            return func(*args, **kwargs)
