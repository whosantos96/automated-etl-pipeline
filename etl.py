"""Load synthetic sales CSV files into a PostgreSQL warehouse."""

import argparse
import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal
import hashlib
import io
import json
from pathlib import Path
import re

import psycopg
from psycopg.types.json import Jsonb


COLUMNS = ["event_id", "sale_date", "region", "amount"]
REGIONS = {"NORTH", "SOUTH", "EAST", "WEST"}
SCHEMA = Path(__file__).with_name("schema.sql")


@dataclass(frozen=True)
class Sale:
    event_id: str
    sale_date: date
    region: str
    amount_cents: int


def normalize(row: dict) -> Sale:
    if set(row) != set(COLUMNS) or any(row[key] is None for key in COLUMNS):
        raise ValueError("expected four columns")
    event_id, iso_date, region, amount = (row[key].strip() for key in COLUMNS)
    if not re.fullmatch(r"[a-zA-Z0-9_-]{1,64}", event_id):
        raise ValueError("invalid event_id")
    if not re.fullmatch(r"[0-9]{4}-[0-9]{2}-[0-9]{2}", iso_date):
        raise ValueError("sale_date must be YYYY-MM-DD")
    try:
        sale_date = date.fromisoformat(iso_date)
    except ValueError as error:
        raise ValueError("invalid sale_date") from error
    region = region.upper()
    if region not in REGIONS:
        raise ValueError("unknown region")
    if not re.fullmatch(r"[0-9]{1,12}(\.[0-9]{1,2})?", amount) or Decimal(amount) <= 0:
        raise ValueError("amount must be positive with up to two decimal places")
    return Sale(event_id, sale_date, region, int(Decimal(amount) * 100))


def parse(content: bytes) -> tuple[list, list]:
    source = io.StringIO(content.decode("utf-8-sig"), newline="")
    reader = csv.DictReader(source, strict=True)
    if reader.fieldnames != COLUMNS:
        raise ValueError("CSV header must be " + ",".join(COLUMNS))
    sales, rejects = [], []
    for row in reader:
        line = reader.line_num
        try:
            sales.append((line, row, normalize(row)))
        except ValueError as error:
            rejects.append((line, str(error), row))
    return sales, rejects


def initialize(db: psycopg.Connection) -> None:
    with db.transaction():
        db.execute(SCHEMA.read_text(encoding="utf-8"))


def load(db: psycopg.Connection, content: bytes) -> dict:
    digest = hashlib.sha256(content).hexdigest()
    sales, rejects = parse(content)
    with db.transaction():
        new_batch = db.execute("""
            INSERT INTO ingest_batch (digest) VALUES (%s)
            ON CONFLICT DO NOTHING RETURNING digest
            """, (digest,)).fetchone()
        if new_batch is None:
            counts = db.execute("""
                SELECT inserted, duplicates, rejected FROM ingest_batch WHERE digest = %s
                """, (digest,)).fetchone()
            return summarize(digest, counts, replayed=True)

        inserted, duplicates = 0, 0
        for line, raw, sale in sorted(sales, key=lambda item: item[2].event_id):
            values = (sale.sale_date, sale.region, sale.amount_cents)
            added = db.execute("""
                INSERT INTO sale (event_id, sale_date, region, amount_cents, batch_digest)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT DO NOTHING RETURNING event_id
                """, (sale.event_id, *values, digest)).fetchone()
            if added:
                inserted += 1
                continue
            previous = db.execute("""
                SELECT sale_date, region, amount_cents FROM sale WHERE event_id = %s
                """, (sale.event_id,)).fetchone()
            if previous == values:
                duplicates += 1
            else:
                rejects.append((line, "event_id conflicts with an existing sale", raw))

        for line, reason, row in rejects:
            raw_row = {key if key is not None else "_extra": value for key, value in row.items()}
            db.execute("""
                INSERT INTO ingest_reject (batch_digest, source_line, reason, raw_row)
                VALUES (%s, %s, %s, %s)
                """, (digest, line, reason, Jsonb(raw_row)))
        counts = (inserted, duplicates, len(rejects))
        db.execute("""
            UPDATE ingest_batch SET inserted = %s, duplicates = %s, rejected = %s WHERE digest = %s
            """, (*counts, digest))
        return summarize(digest, counts, replayed=False)


def summarize(digest: str, counts: tuple, replayed: bool) -> dict:
    inserted, duplicates, rejected = counts
    return dict(digest=digest, replayed=replayed, inserted=inserted, duplicates=duplicates,
                rejected=rejected)


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    commands.add_parser("init")
    commands.add_parser("report")
    ingest = commands.add_parser("load")
    ingest.add_argument("source", type=Path)
    args = parser.parse_args()
    try:
        with psycopg.connect(autocommit=True) as db:
            if args.command == "init":
                initialize(db)
            elif args.command == "load":
                print(json.dumps(load(db, args.source.read_bytes()), indent=2))
            else:
                rows = db.execute("""
                    SELECT sale_date, region, transactions, total_cents
                    FROM daily_sales ORDER BY sale_date, region
                    """).fetchall()
                print(json.dumps([
                    dict(sale_date=day.isoformat(), region=region, transactions=count,
                         total_cents=int(cents))
                    for day, region, count, cents in rows
                ], indent=2))
    except (OSError, ValueError, csv.Error, psycopg.Error) as error:
        # Database connection errors may contain details about local infrastructure.
        if isinstance(error, psycopg.Error):
            parser.exit(1, f"Database operation failed ({type(error).__name__}). Check connection and schema.\n")
        parser.exit(1, f"ETL failed: {error}\n")


if __name__ == "__main__":
    main()
