"""Command-line entry point for dask-dag-bench."""
from __future__ import annotations

import argparse

from dask_dag_bench import __version__


def main() -> None:
    parser = argparse.ArgumentParser(
        prog="dask-dag-bench",
        description="Synthetic Dask DAG generator and scheduler benchmark suite.",
    )
    parser.add_argument("--version", action="version", version=f"%(prog)s {__version__}")
    parser.parse_args()
    print(f"dask-dag-bench {__version__} ready. Use --help for options.")


if __name__ == "__main__":
    main()
