"""Environment smoke test for the Spark SQL ETL project."""

from __future__ import annotations

import os
import socket

from dotenv import load_dotenv

from src.common.spark_session import create_spark_session


def main() -> None:
    load_dotenv()
    spark = create_spark_session()
    try:
        print("=" * 60)
        print(f"MEMBER_ID   : {os.getenv('MEMBER_ID', 'setup_check')}")
        print(f"MEMBER_NAME : {os.getenv('MEMBER_NAME', 'Unknown')}")
        print(f"MACHINE     : {socket.gethostname()}")
        print(f"SPARK       : {spark.version}")
        print("SETUP       : OK")
        print("=" * 60)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()

