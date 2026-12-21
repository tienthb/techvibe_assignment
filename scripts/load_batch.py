import argparse
import sys
from pathlib import Path

import duckdb


DATABASE = Path(__file__).resolve().parents[1] / "jaffle_shop.duckdb"
TABLES = ("cdc_orders", "cdc_payments", "customers")


def load_temp(con: duckdb.DuckDBPyConnection, table: str, path: Path) -> None:
    con.execute(
        f"CREATE TEMP TABLE csv_{table} AS "
        "SELECT * FROM read_csv(?, header = true, all_varchar = true)",
        [str(path)],
    )
    csv_columns = {row[0] for row in con.execute(f"DESCRIBE csv_{table}").fetchall()}
    target_columns = {row[0] for row in con.execute(f"DESCRIBE raw.{table}").fetchall()}
    missing = target_columns - csv_columns
    if missing:
        raise ValueError(f"{path}: missing columns {sorted(missing)}")
    for column in sorted(csv_columns - target_columns):
        con.execute(f'ALTER TABLE raw.{table} ADD COLUMN "{column}" VARCHAR')
        print(f"Added new column raw.{table}.{column}")

    con.execute(f"CREATE TEMP TABLE temp_{table} AS SELECT * FROM raw.{table} WHERE false")
    con.execute(f"INSERT INTO temp_{table} BY NAME SELECT * FROM csv_{table}")


def incremental_load(con: duckdb.DuckDBPyConnection, table: str) -> None:
    con.execute(f"INSERT INTO raw.{table} BY NAME SELECT * FROM temp_{table}")


def full_load(con: duckdb.DuckDBPyConnection, table: str) -> None:
    con.execute(f"DROP TABLE raw.{table}")
    con.execute(f"CREATE TABLE raw.{table} AS SELECT * FROM temp_{table}")


def load_batch(batch_dir: Path, database: Path) -> None:
    if not database.is_file():
        raise FileNotFoundError(f"Database not found: {database}. Run setup_db.py first.")
    files = {table: batch_dir / f"{table}.csv" for table in TABLES}
    for path in files.values():
        if not path.is_file():
            raise FileNotFoundError(f"Required CSV file not found: {path}")

    with duckdb.connect(str(database)) as con:
        con.execute("BEGIN")
        for table in TABLES:
            load_temp(con, table, files[table])
            if table == "customers":
                full_load(con, table)
            else:
                incremental_load(con, table)
        con.execute("COMMIT")

    print(f"Loaded {batch_dir} into {database}")


def main() -> int:
    parser = argparse.ArgumentParser(description="Load one batch of CSV files into DuckDB.")
    parser.add_argument("batch_dir", type=Path, help="Directory containing the three batch CSV files")
    parser.add_argument("--database", type=Path, default=DATABASE, help="DuckDB database path")
    args = parser.parse_args()
    try:
        load_batch(args.batch_dir, args.database)
    except (duckdb.Error, OSError, ValueError) as exc:
        print(f"Batch load failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
