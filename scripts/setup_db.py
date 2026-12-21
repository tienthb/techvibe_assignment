import argparse
import sys
from pathlib import Path

import duckdb


DATABASE = Path(__file__).resolve().parents[1] / "jaffle_shop.duckdb"


def main() -> int:
    parser = argparse.ArgumentParser(description="Create the raw DuckDB tables.")
    parser.add_argument("--database", type=Path, default=DATABASE, help="DuckDB database path")
    args = parser.parse_args()

    try:
        with duckdb.connect(str(args.database)) as con:
            con.execute("BEGIN")
            con.execute("CREATE SCHEMA IF NOT EXISTS raw")
            con.execute("""
                CREATE TABLE IF NOT EXISTS raw.cdc_orders (
                    event_id VARCHAR, kafka_offset BIGINT, op VARCHAR, lsn BIGINT,
                    source_ts TIMESTAMPTZ, ingested_at TIMESTAMPTZ, id BIGINT,
                    user_id BIGINT, status VARCHAR, created_at TIMESTAMPTZ,
                    updated_at TIMESTAMPTZ
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS raw.cdc_payments (
                    event_id VARCHAR, kafka_offset BIGINT, op VARCHAR, lsn BIGINT,
                    source_ts TIMESTAMPTZ, ingested_at TIMESTAMPTZ, id BIGINT,
                    order_id BIGINT, payment_method VARCHAR, amount BIGINT,
                    status VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ
                )
            """)
            con.execute("""
                CREATE TABLE IF NOT EXISTS raw.customers (
                    id BIGINT, first_name VARCHAR, last_name VARCHAR, email VARCHAR,
                    phone VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ,
                    is_test BOOLEAN
                )
            """)
            con.execute("COMMIT")
    except (duckdb.Error, OSError) as exc:
        print(f"Database setup failed: {exc}", file=sys.stderr)
        return 1

    print(f"Raw tables ready in {args.database}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
