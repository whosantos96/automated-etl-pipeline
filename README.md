# Automated ETL Pipeline

An idempotent CSV-to-PostgreSQL pipeline for synthetic retail events. The CLI normalizes sales, saves row-level rejects and builds a daily sales view for downstream BI.

## Docker demo

Set `ETL_DB_PASSWORD` in your environment, then run:

```sh
docker compose run --rm etl init
docker compose run --rm etl load examples/sales.csv
docker compose run --rm etl report
```

The sample inserts three sales, counts one repeated event, and quarantines three rows. Running the same load again returns the recorded batch summary. The NORTH total for January 5 is 3,995 cents.

## Local development

Use Python 3.12 and PostgreSQL 17. Set PostgreSQL connection environment variables (`PGHOST`, `PGPORT`, `PGDATABASE`, `PGUSER` and `PGPASSWORD`) for a dedicated database.

```sh
python -m pip install -r requirements.txt
python -m unittest -v
python etl.py init
python etl.py load examples/sales.csv
python etl.py report
```

Set `ETL_INTEGRATION=1` and run the tests to exercise PostgreSQL. Integration tests create and remove their own schemas. To query rejects, inspect `ingest_reject` ordered by `batch_digest, source_line`.

## Data contract

- Use a UTF-8 CSV with `event_id,sale_date,region,amount` in that order. Dates use ISO YYYY-MM-DD. Regions normalize to NORTH, SOUTH, EAST or WEST. Positive amounts support two decimal places and become integer cents.
- A SHA-256 hash identifies exact input bytes. Event IDs are immutable across batches. Identical events count as duplicates and conflicting values go to the reject table.
- A transaction commits the warehouse changes, reject rows and batch record together. Parsing buffers one file in memory, which suits the included demo and small bounded batches.
