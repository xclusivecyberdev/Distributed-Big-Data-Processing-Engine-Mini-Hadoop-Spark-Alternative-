"""Data writers for various file formats."""

import json
import csv
from abc import ABC, abstractmethod
from typing import List, Any
from pathlib import Path


class DataWriter(ABC):
    """Base class for data writers."""

    @abstractmethod
    def write(self, data: List[Any], path: str):
        """Write data to a file."""
        pass


class TextWriter(DataWriter):
    """Writer for plain text files."""

    def write(self, data: List[str], path: str):
        """Write data to text file."""
        with open(path, 'w', encoding='utf-8') as f:
            for line in data:
                f.write(str(line) + '\n')


class CSVWriter(DataWriter):
    """Writer for CSV files."""

    def __init__(self, header: List[str] = None, delimiter: str = ','):
        """
        Initialize CSV writer.

        Args:
            header: Column headers
            delimiter: Field delimiter
        """
        self.header = header
        self.delimiter = delimiter

    def write(self, data: List[dict], path: str):
        """Write data to CSV file."""
        if not data:
            return

        with open(path, 'w', encoding='utf-8', newline='') as f:
            if isinstance(data[0], dict):
                # Write dictionaries
                fieldnames = self.header or list(data[0].keys())
                writer = csv.DictWriter(f, fieldnames=fieldnames, delimiter=self.delimiter)
                writer.writeheader()
                writer.writerows(data)
            else:
                # Write lists/tuples
                writer = csv.writer(f, delimiter=self.delimiter)
                if self.header:
                    writer.writerow(self.header)
                writer.writerows(data)


class JSONWriter(DataWriter):
    """Writer for JSON files."""

    def __init__(self, lines: bool = False, indent: int = 2):
        """
        Initialize JSON writer.

        Args:
            lines: If True, write JSON Lines format (one JSON object per line)
            indent: Indentation level for pretty printing
        """
        self.lines = lines
        self.indent = indent

    def write(self, data: List[dict], path: str):
        """Write data to JSON file."""
        with open(path, 'w', encoding='utf-8') as f:
            if self.lines:
                for item in data:
                    f.write(json.dumps(item) + '\n')
            else:
                json.dump(data, f, indent=self.indent)


class ParquetWriter(DataWriter):
    """Writer for Parquet files."""

    def write(self, data: List[dict], path: str):
        """Write data to Parquet file."""
        try:
            import pyarrow as pa
            import pyarrow.parquet as pq
        except ImportError:
            raise ImportError("pyarrow is required to write Parquet files")

        # Convert to PyArrow table
        table = pa.Table.from_pylist(data)
        pq.write_table(table, path)


def create_writer(file_path: str, **kwargs) -> DataWriter:
    """
    Factory function to create appropriate writer based on file extension.

    Args:
        file_path: Path to the file
        **kwargs: Additional arguments for the writer

    Returns:
        DataWriter instance
    """
    path = Path(file_path)
    suffix = path.suffix.lower()

    if suffix == '.txt' or suffix == '.log':
        return TextWriter()
    elif suffix == '.csv':
        return CSVWriter(**kwargs)
    elif suffix == '.json' or suffix == '.jsonl':
        lines = suffix == '.jsonl' or kwargs.get('lines', False)
        return JSONWriter(lines=lines, **kwargs)
    elif suffix == '.parquet':
        return ParquetWriter()
    else:
        # Default to text writer
        return TextWriter()


def write_file(data: List[Any], file_path: str, **kwargs):
    """
    Convenience function to write a file.

    Args:
        data: Data to write
        file_path: Path to the file
        **kwargs: Additional arguments for the writer
    """
    writer = create_writer(file_path, **kwargs)
    writer.write(data, file_path)
