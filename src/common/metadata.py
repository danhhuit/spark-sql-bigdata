"""Attach execution metadata to Spark DataFrames."""

from __future__ import annotations

import os
import socket

from pyspark.sql import DataFrame
from pyspark.sql.functions import current_timestamp, lit


def add_execution_metadata(dataframe: DataFrame) -> DataFrame:
    """Add member, machine, and processing time columns."""
    return (
        dataframe.withColumn("processed_by", lit(os.getenv("MEMBER_NAME", "Unknown")))
        .withColumn("member_id", lit(os.getenv("MEMBER_ID", "unknown")))
        .withColumn("machine_name", lit(socket.gethostname()))
        .withColumn("processed_at", current_timestamp())
    )

