"""Logging utilities for PyFlow."""

import logging
import sys
from typing import Optional


class ColoredFormatter(logging.Formatter):
    """Custom formatter with colors for different log levels."""

    COLORS = {
        'DEBUG': '\033[36m',    # Cyan
        'INFO': '\033[32m',     # Green
        'WARNING': '\033[33m',  # Yellow
        'ERROR': '\033[31m',    # Red
        'CRITICAL': '\033[35m', # Magenta
    }
    RESET = '\033[0m'

    def format(self, record):
        if record.levelname in self.COLORS:
            record.levelname = f"{self.COLORS[record.levelname]}{record.levelname}{self.RESET}"
        return super().format(record)


def setup_logger(name: str, level: str = "INFO") -> logging.Logger:
    """
    Setup a logger with colored output.

    Args:
        name: Logger name
        level: Log level (DEBUG, INFO, WARNING, ERROR, CRITICAL)

    Returns:
        Configured logger instance
    """
    logger = logging.getLogger(name)
    logger.setLevel(getattr(logging, level.upper()))

    # Remove existing handlers
    logger.handlers.clear()

    # Console handler
    console_handler = logging.StreamHandler(sys.stdout)
    console_handler.setLevel(getattr(logging, level.upper()))

    # Format
    formatter = ColoredFormatter(
        '%(asctime)s - %(name)s - %(levelname)s - %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S'
    )
    console_handler.setFormatter(formatter)

    logger.addHandler(console_handler)
    return logger


class JobLogger:
    """Logger for tracking job execution with structured logging."""

    def __init__(self, job_id: str):
        self.job_id = job_id
        self.logger = setup_logger(f"Job-{job_id}")
        self.events = []

    def log_event(self, event_type: str, message: str, metadata: Optional[dict] = None):
        """Log a job event with metadata."""
        import time

        event = {
            "job_id": self.job_id,
            "timestamp": time.time(),
            "event_type": event_type,
            "message": message,
            "metadata": metadata or {}
        }
        self.events.append(event)

        log_msg = f"[{event_type}] {message}"
        if metadata:
            log_msg += f" | {metadata}"

        if event_type == "ERROR":
            self.logger.error(log_msg)
        elif event_type == "WARNING":
            self.logger.warning(log_msg)
        else:
            self.logger.info(log_msg)

    def get_events(self):
        """Get all logged events."""
        return self.events
