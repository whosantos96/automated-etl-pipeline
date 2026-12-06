from pathlib import Path
import os
import unittest
import uuid

import psycopg
from psycopg import sql

from etl import initialize, load, normalize, parse


SAMPLE = Path(__file__).with_name("examples") / "sales.csv"


class ParsingTest(unittest.TestCase):
    def test_normalizes_and_quarantines_invalid_rows(self):
        sales, rejects = parse(SAMPLE.read_bytes())
        self.assertEqual((5, 2), (len(sales), len(rejects)))
        self.assertEqual(("NORTH", 2995), (sales[1][2].region, sales[1][2].amount_cents))

    def test_rejects_unknown_headers_and_fractional_cents(self):
        with self.assertRaises(ValueError):
            parse(b"wrong,csv\n")
        with self.assertRaises(ValueError):
            normalize(dict(event_id="a", sale_date="2026-01-01", region="north", amount="1.005"))


@unittest.skipUnless(os.environ.get("ETL_INTEGRATION") == "1", "set ETL_INTEGRATION=1 to use PostgreSQL")
class WarehouseTest(unittest.TestCase):
    def setUp(self):
        self.db = psycopg.connect(autocommit=True)
        self.addCleanup(self.db.close)
        identifier = sql.Identifier("etl_test_" + uuid.uuid4().hex)
        self.db.execute(sql.SQL("CREATE SCHEMA {}").format(identifier))
        self.addCleanup(self.db.execute, sql.SQL("DROP SCHEMA {} CASCADE").format(identifier))
        self.db.execute(sql.SQL("SET search_path TO {}").format(identifier))
        initialize(self.db)

    def test_rerun_and_conflicts_preserve_totals(self):
        data = SAMPLE.read_bytes()
        first = load(self.db, data)
        self.assertFalse(first["replayed"])
        self.assertEqual((3, 1, 3), (first["inserted"], first["duplicates"], first["rejected"]))
        self.assertEqual(first | {"replayed": True}, load(self.db, data))
        second = load(self.db, b"event_id,sale_date,region,amount\ndemo-002,2026-01-05,north,30\n")
        self.assertEqual((0, 1), (second["inserted"], second["rejected"]))
        rows = self.db.execute("SELECT region, total_cents FROM daily_sales ORDER BY region").fetchall()
        self.assertEqual([("NORTH", 3995), ("SOUTH", 12599)], rows)

    def test_failed_load_rolls_back_batch(self):
        self.db.execute("ALTER TABLE sale ADD CHECK (amount_cents < 10000)")
        with self.assertRaises(psycopg.errors.CheckViolation):
            load(self.db, SAMPLE.read_bytes())
        self.assertEqual((0,), self.db.execute("SELECT COUNT(*) FROM ingest_batch").fetchone())
        self.assertEqual((0,), self.db.execute("SELECT COUNT(*) FROM sale").fetchone())
