"""Data readers for various file formats."""

import json
import csv
from abc import ABC, abstractmethod
from typing import List, Any, Iterator
from pathlib import Path


class DataReader(ABC):
    """Base class for data readers."""

    @abstractmethod
    def read(self, path: str) -> List[Any]:
        """Read data from a file."""
        pass

    @abstractmethod
    def read_chunked(self, path: str, chunk_size: int) -> Iterator[List[Any]]:
        """Read data in chunks for distributed processing."""
        pass


class TextReader(DataReader):
    """Reader for plain text files."""

    def read(self, path: str) -> List[str]:
        """Read entire text file."""
        with open(path, 'r', encoding='utf-8') as f:
            return [line.rstrip('\n') for line in f]

    def read_chunked(self, path: str, chunk_size: int = 1000) -> Iterator[List[str]]:
        """Read text file in chunks."""
        chunk = []
        with open(path, 'r', encoding='utf-8') as f:
            for line in f:
                chunk.append(line.rstrip('\n'))
                if len(chunk) >= chunk_size:
                    yield chunk
                    chunk = []

            if chunk:
                yield chunk


class CSVReader(DataReader):
    """Reader for CSV files."""

    def __init__(self, header: bool = True, delimiter: str = ','):
        """
        Initialize CSV reader.

        Args:
            header: Whether the first row is a header
            delimiter: Field delimiter
        """
        self.header = header
        self.delimiter = delimiter

    def read(self, path: str) -> List[dict]:
        """Read entire CSV file."""
        with open(path, 'r', encoding='utf-8') as f:
            if self.header:
                reader = csv.DictReader(f, delimiter=self.delimiter)
                return list(reader)
            else:
                reader = csv.reader(f, delimiter=self.delimiter)
                return list(reader)

    def read_chunked(self, path: str, chunk_size: int = 1000) -> Iterator[List[dict]]:
        """Read CSV file in chunks."""
        chunk = []
        with open(path, 'r', encoding='utf-8') as f:
            if self.header:
                reader = csv.DictReader(f, delimiter=self.delimiter)
            else:
                reader = csv.reader(f, delimiter=self.delimiter)

            for row in reader:
                chunk.append(row)
                if len(chunk) >= chunk_size:
                    yield chunk
                    chunk = []

            if chunk:
                yield chunk


class JSONReader(DataReader):
    """Reader for JSON files."""

    def __init__(self, lines: bool = False):
        """
        Initialize JSON reader.

        Args:
            lines: If True, read JSON Lines format (one JSON object per line)
        """
        self.lines = lines

    def read(self, path: str) -> List[dict]:
        """Read entire JSON file."""
        with open(path, 'r', encoding='utf-8') as f:
            if self.lines:
                return [json.loads(line) for line in f]
            else:
                data = json.load(f)
                # Ensure we return a list
                return data if isinstance(data, list) else [data]

    def read_chunked(self, path: str, chunk_size: int = 1000) -> Iterator[List[dict]]:
        """Read JSON file in chunks."""
        if self.lines:
            # For JSON Lines, read line by line
            chunk = []
            with open(path, 'r', encoding='utf-8') as f:
                for line in f:
                    chunk.append(json.loads(line))
                    if len(chunk) >= chunk_size:
                        yield chunk
                        chunk = []

                if chunk:
                    yield chunk
        else:
            # For regular JSON, read entire file and chunk
            data = self.read(path)
            for i in range(0, len(data), chunk_size):
                yield data[i:i + chunk_size]


class ParquetReader(DataReader):
    """Reader for Parquet files."""

    def read(self, path: str) -> List[dict]:
        """Read entire Parquet file."""
        try:
            import pyarrow.parquet as pq
        except ImportError:
            raise ImportError("pyarrow is required to read Parquet files")

        table = pq.read_table(path)
        # Convert to list of dictionaries
        return table.to_pylist()

    def read_chunked(self, path: str, chunk_size: int = 1000) -> Iterator[List[dict]]:
        """Read Parquet file in chunks."""
        try:
            import pyarrow.parquet as pq
        except ImportError:
            raise ImportError("pyarrow is required to read Parquet files")

        parquet_file = pq.ParquetFile(path)

        for batch in parquet_file.iter_batches(batch_size=chunk_size):
            yield batch.to_pylist()


def create_reader(file_path: str, **kwargs) -> DataReader:
    """
    Factory function to create appropriate reader based on file extension.

    Args:
        file_path: Path to the file
        **kwargs: Additional arguments for the reader

    Returns:
        DataReader instance
    """
    path = Path(file_path)
    suffix = path.suffix.lower()

    if suffix == '.txt' or suffix == '.log':
        return TextReader()
    elif suffix == '.csv':
        return CSVReader(**kwargs)
    elif suffix == '.json' or suffix == '.jsonl':
        lines = suffix == '.jsonl' or kwargs.get('lines', False)
        return JSONReader(lines=lines)
    elif suffix == '.parquet':
        return ParquetReader()
    else:
        # Default to text reader
        return TextReader()


def read_file(file_path: str, chunked: bool = False, chunk_size: int = 1000, **kwargs):
    """
    Convenience function to read a file.

    Args:
        file_path: Path to the file
        chunked: Whether to read in chunks
        chunk_size: Size of each chunk
        **kwargs: Additional arguments for the reader

    Returns:
        Data (list or iterator of lists)
    """
    reader = create_reader(file_path, **kwargs)

    if chunked:
        return reader.read_chunked(file_path, chunk_size)
    else:
        return reader.read(file_path)
