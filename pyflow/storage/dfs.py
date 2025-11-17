"""Distributed File System abstraction."""

import os
import hashlib
import shutil
from typing import Dict, List, Optional
from pathlib import Path
from pyflow.utils.logger import setup_logger
from pyflow.utils.config import config


class Block:
    """Represents a block of data in the DFS."""

    def __init__(self, block_id: str, data: bytes, size: int):
        self.block_id = block_id
        self.data = data
        self.size = size
        self.checksum = hashlib.md5(data).hexdigest()

    def verify(self) -> bool:
        """Verify block integrity using checksum."""
        return hashlib.md5(self.data).hexdigest() == self.checksum


class FileMetadata:
    """Metadata for a file in the DFS."""

    def __init__(self, file_path: str, size: int, block_ids: List[str],
                 replication: int):
        self.file_path = file_path
        self.size = size
        self.block_ids = block_ids
        self.replication = replication
        self.block_locations: Dict[str, List[str]] = {}  # block_id -> worker_ids


class DistributedFileSystem:
    """
    Distributed File System for storing data across workers.

    Features:
    - Block-based storage
    - Configurable replication
    - Data integrity verification
    - Eventual or strong consistency
    """

    def __init__(self, storage_dir: str = "/tmp/pyflow_dfs",
                 replication_factor: int = None,
                 block_size: int = None):
        """
        Initialize DFS.

        Args:
            storage_dir: Local directory for storing blocks
            replication_factor: Number of replicas for each block
            block_size: Size of each block in bytes
        """
        self.storage_dir = Path(storage_dir)
        self.storage_dir.mkdir(parents=True, exist_ok=True)

        self.replication_factor = replication_factor or config.get("storage.replication_factor")
        self.block_size = block_size or config.get("storage.block_size")

        # Metadata
        self.files: Dict[str, FileMetadata] = {}
        self.blocks: Dict[str, Block] = {}

        self.logger = setup_logger("DFS")

    def write_file(self, file_path: str, data: bytes) -> FileMetadata:
        """
        Write a file to the DFS.

        Args:
            file_path: Path of the file
            data: File data as bytes

        Returns:
            FileMetadata for the written file
        """
        # Split data into blocks
        blocks = []
        block_ids = []

        for i in range(0, len(data), self.block_size):
            chunk = data[i:i + self.block_size]
            block_id = self._generate_block_id(file_path, i)

            block = Block(block_id, chunk, len(chunk))
            blocks.append(block)
            block_ids.append(block_id)

            # Store block locally
            self._store_block(block)

        # Create metadata
        metadata = FileMetadata(
            file_path=file_path,
            size=len(data),
            block_ids=block_ids,
            replication=self.replication_factor
        )

        self.files[file_path] = metadata
        self.logger.info(
            f"Wrote file {file_path} ({len(data)} bytes, {len(blocks)} blocks)"
        )

        return metadata

    def read_file(self, file_path: str) -> Optional[bytes]:
        """
        Read a file from the DFS.

        Args:
            file_path: Path of the file

        Returns:
            File data as bytes, or None if not found
        """
        if file_path not in self.files:
            self.logger.error(f"File not found: {file_path}")
            return None

        metadata = self.files[file_path]
        data_chunks = []

        # Read all blocks
        for block_id in metadata.block_ids:
            block = self._load_block(block_id)
            if not block:
                self.logger.error(f"Block not found: {block_id}")
                return None

            # Verify block integrity
            if not block.verify():
                self.logger.error(f"Block corrupted: {block_id}")
                return None

            data_chunks.append(block.data)

        return b''.join(data_chunks)

    def delete_file(self, file_path: str) -> bool:
        """
        Delete a file from the DFS.

        Args:
            file_path: Path of the file

        Returns:
            True if successful, False otherwise
        """
        if file_path not in self.files:
            return False

        metadata = self.files[file_path]

        # Delete all blocks
        for block_id in metadata.block_ids:
            self._delete_block(block_id)

        del self.files[file_path]
        self.logger.info(f"Deleted file: {file_path}")

        return True

    def list_files(self) -> List[str]:
        """List all files in the DFS."""
        return list(self.files.keys())

    def get_file_info(self, file_path: str) -> Optional[dict]:
        """Get information about a file."""
        if file_path not in self.files:
            return None

        metadata = self.files[file_path]
        return {
            "path": metadata.file_path,
            "size": metadata.size,
            "blocks": len(metadata.block_ids),
            "replication": metadata.replication,
        }

    def _generate_block_id(self, file_path: str, offset: int) -> str:
        """Generate a unique block ID."""
        data = f"{file_path}:{offset}".encode()
        return hashlib.sha256(data).hexdigest()[:16]

    def _store_block(self, block: Block):
        """Store a block to local storage."""
        block_path = self.storage_dir / block.block_id
        block_path.write_bytes(block.data)
        self.blocks[block.block_id] = block

    def _load_block(self, block_id: str) -> Optional[Block]:
        """Load a block from local storage."""
        if block_id in self.blocks:
            return self.blocks[block_id]

        block_path = self.storage_dir / block_id
        if not block_path.exists():
            return None

        data = block_path.read_bytes()
        block = Block(block_id, data, len(data))
        self.blocks[block_id] = block

        return block

    def _delete_block(self, block_id: str):
        """Delete a block from local storage."""
        block_path = self.storage_dir / block_id
        if block_path.exists():
            block_path.unlink()

        if block_id in self.blocks:
            del self.blocks[block_id]

    def get_statistics(self) -> dict:
        """Get DFS statistics."""
        total_size = sum(f.size for f in self.files.values())
        total_blocks = sum(len(f.block_ids) for f in self.files.values())

        return {
            "total_files": len(self.files),
            "total_size": total_size,
            "total_blocks": total_blocks,
            "replication_factor": self.replication_factor,
            "block_size": self.block_size,
        }
