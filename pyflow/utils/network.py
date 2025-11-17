"""Network utilities for PyFlow."""

import socket
import pickle
import struct
import msgpack
from typing import Any


def get_local_ip() -> str:
    """Get the local IP address."""
    try:
        # Create a socket to determine local IP
        s = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        s.connect(("8.8.8.8", 80))
        ip = s.getsockname()[0]
        s.close()
        return ip
    except Exception:
        return "127.0.0.1"


def serialize_data(data: Any, format: str = "msgpack") -> bytes:
    """
    Serialize data for network transmission.

    Args:
        data: Data to serialize
        format: Serialization format ('msgpack' or 'pickle')

    Returns:
        Serialized bytes
    """
    if format == "msgpack":
        return msgpack.packb(data, use_bin_type=True)
    else:
        return pickle.dumps(data)


def deserialize_data(data: bytes, format: str = "msgpack") -> Any:
    """
    Deserialize data from network transmission.

    Args:
        data: Serialized bytes
        format: Serialization format ('msgpack' or 'pickle')

    Returns:
        Deserialized data
    """
    if format == "msgpack":
        return msgpack.unpackb(data, raw=False)
    else:
        return pickle.loads(data)


def send_message(sock: socket.socket, message: dict, format: str = "msgpack"):
    """
    Send a message over a socket with length prefix.

    Args:
        sock: Socket to send on
        message: Message dictionary to send
        format: Serialization format
    """
    data = serialize_data(message, format)
    # Send length prefix (4 bytes) then data
    sock.sendall(struct.pack(">I", len(data)))
    sock.sendall(data)


def receive_message(sock: socket.socket, format: str = "msgpack") -> dict:
    """
    Receive a message from a socket with length prefix.

    Args:
        sock: Socket to receive from
        format: Serialization format

    Returns:
        Received message dictionary
    """
    # Receive length prefix (4 bytes)
    length_data = sock.recv(4)
    if not length_data:
        return None

    length = struct.unpack(">I", length_data)[0]

    # Receive message data
    data = b""
    while len(data) < length:
        chunk = sock.recv(min(length - len(data), 4096))
        if not chunk:
            break
        data += chunk

    return deserialize_data(data, format)


def parse_address(address: str) -> tuple:
    """
    Parse an address string into (host, port) tuple.

    Args:
        address: Address string in format "host:port"

    Returns:
        (host, port) tuple
    """
    if ":" in address:
        host, port = address.split(":", 1)
        return host, int(port)
    return address, 5000
