"""Smoke tests verifying the environment and package setup."""
from __future__ import annotations

import dask
import distributed
import numpy as np
import streamlit

import dask_dag_bench


def test_package_imports() -> None:
    assert dask_dag_bench.__version__ == "0.1.0"
    assert dask.__version__
    assert distributed.__version__
    assert np.__version__
    assert streamlit.__version__


def test_minimal_delayed_execution() -> None:
    @dask.delayed
    def inc(x: int) -> int:
        return x + 1

    graph = inc(inc(1))
    result = dask.compute(graph, scheduler="synchronous")[0]
    assert result == 3
