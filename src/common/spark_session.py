"""Create the shared local Spark session."""

from __future__ import annotations

import os
import sys
from pathlib import Path

from pyspark.sql import SparkSession


def _configure_windows_hadoop(project_root: Path) -> None:
    """Expose the project-local Hadoop native tools to the Spark JVM."""
    if os.name != "nt":
        return

    hadoop_home = project_root / "tools" / "hadoop-3.5.0"
    hadoop_bin = hadoop_home / "bin"
    winutils_path = hadoop_bin / "winutils.exe"
    hadoop_dll_path = hadoop_bin / "hadoop.dll"
    if not winutils_path.is_file() or not hadoop_dll_path.is_file():
        raise RuntimeError(
            "Hadoop 3.5.0 Windows native tools are missing. "
            "Run .\\scripts\\setup_hadoop_windows.ps1 first."
        )

    os.environ["HADOOP_HOME"] = str(hadoop_home)
    path_parts = os.environ.get("PATH", "").split(os.pathsep)
    if str(hadoop_bin).casefold() not in {part.casefold() for part in path_parts}:
        os.environ["PATH"] = os.pathsep.join([str(hadoop_bin), *path_parts])


def create_spark_session() -> SparkSession:
    """Return a local SparkSession tagged with the current member id."""
    member_id = os.getenv("MEMBER_ID", "setup_check")

    # Some Windows desktop/sandbox launchers expose a temporary directory that
    # breaks Java NIO's internal AF_UNIX selector pipe. A project-local,
    # space-free directory keeps Spark/Netty startup deterministic.
    project_root = Path(__file__).resolve().parents[2]
    _configure_windows_hadoop(project_root)
    java_temp = project_root / ".java-tmp"
    java_temp.mkdir(exist_ok=True)
    java_temp_value = str(java_temp)
    os.environ["TEMP"] = java_temp_value
    os.environ["TMP"] = java_temp_value

    java_tool_options = os.environ.get("JAVA_TOOL_OPTIONS", "").strip()
    if "jdk.net.unixdomain.tmpdir" not in java_tool_options:
        unix_temp_option = f"-Djdk.net.unixdomain.tmpdir={java_temp_value}"
        os.environ["JAVA_TOOL_OPTIONS"] = " ".join(
            value for value in (java_tool_options, unix_temp_option) if value
        )

    # Keep Spark workers on the same Python minor version as the driver.
    # This is especially important when Windows has multiple Python versions.
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
    return (
        SparkSession.builder.master("local[*]")
        .appName(f"SparkSQL-ETL-{member_id}")
        .config("spark.sql.session.timeZone", "Asia/Ho_Chi_Minh")
        .config("spark.sql.shuffle.partitions", "4")
        .getOrCreate()
    )

