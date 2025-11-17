"""PyFlow context - entry point for users."""

from typing import List, Any
from pyflow.core.dataset import Dataset
from pyflow.io.readers import read_file
from pyflow.utils.logger import setup_logger
from pyflow.utils.config import config


class PyFlowContext:
    """
    Entry point for PyFlow applications.

    Similar to SparkContext in Apache Spark, this provides methods
    to create datasets and configure the execution environment.
    """

    def __init__(self, master: str = "local", app_name: str = "PyFlow"):
        """
        Initialize PyFlow context.

        Args:
            master: Master node URL (e.g., "localhost:5000" or "local")
            app_name: Application name
        """
        self.master = master
        self.app_name = app_name
        self.is_local = master == "local"

        self.logger = setup_logger("PyFlowContext")
        self.logger.info(f"Initialized PyFlow context: {app_name} on {master}")

    def parallelize(self, data: List[Any], num_partitions: int = 4) -> Dataset:
        """
        Create a dataset from a Python list.

        Args:
            data: Python list of data
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        self.logger.info(f"Creating dataset from {len(data)} elements")
        return Dataset(data, context=self, num_partitions=num_partitions)

    def read_text(self, path: str, num_partitions: int = 4) -> Dataset:
        """
        Read a text file.

        Args:
            path: File path
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        self.logger.info(f"Reading text file: {path}")
        data = read_file(path)
        return Dataset(data, context=self, num_partitions=num_partitions)

    def read_csv(self, path: str, header: bool = True, delimiter: str = ',',
                 num_partitions: int = 4) -> Dataset:
        """
        Read a CSV file.

        Args:
            path: File path
            header: Whether the first row is a header
            delimiter: Field delimiter
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        self.logger.info(f"Reading CSV file: {path}")
        data = read_file(path, header=header, delimiter=delimiter)
        return Dataset(data, context=self, num_partitions=num_partitions)

    def read_json(self, path: str, lines: bool = False,
                  num_partitions: int = 4) -> Dataset:
        """
        Read a JSON file.

        Args:
            path: File path
            lines: If True, read JSON Lines format
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        self.logger.info(f"Reading JSON file: {path}")
        data = read_file(path, lines=lines)
        return Dataset(data, context=self, num_partitions=num_partitions)

    def read_parquet(self, path: str, num_partitions: int = 4) -> Dataset:
        """
        Read a Parquet file.

        Args:
            path: File path
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        self.logger.info(f"Reading Parquet file: {path}")
        data = read_file(path)
        return Dataset(data, context=self, num_partitions=num_partitions)

    def empty_dataset(self, num_partitions: int = 4) -> Dataset:
        """
        Create an empty dataset.

        Args:
            num_partitions: Number of partitions

        Returns:
            Empty Dataset
        """
        return Dataset([], context=self, num_partitions=num_partitions)

    def range(self, start: int, end: int, step: int = 1,
              num_partitions: int = 4) -> Dataset:
        """
        Create a dataset from a range of integers.

        Args:
            start: Start value
            end: End value (exclusive)
            step: Step size
            num_partitions: Number of partitions

        Returns:
            Dataset
        """
        data = list(range(start, end, step))
        return Dataset(data, context=self, num_partitions=num_partitions)

    def stop(self):
        """Stop the PyFlow context."""
        self.logger.info("Stopping PyFlow context")
        # In a real implementation, this would clean up resources
