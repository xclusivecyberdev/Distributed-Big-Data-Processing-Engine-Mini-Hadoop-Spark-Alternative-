"""
PyFlow - Distributed Big Data Processing Engine

A simplified, educational distributed data processing framework inspired by
Apache Spark and Hadoop MapReduce.
"""

__version__ = "0.1.0"

from pyflow.core.context import PyFlowContext
from pyflow.core.dataset import Dataset

__all__ = ["PyFlowContext", "Dataset"]
