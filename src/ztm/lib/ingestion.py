"""Batch file ingestion for a single writer. Commit data before the ledger."""
LEDGER_SCHEMA = '_source_file STRING, _payload_sha STRING'

def _candidates(spark, files):
    raise NotImplementedError

def ingest_new_files(spark, raw_glob, bronze_path):
    raise NotImplementedError
