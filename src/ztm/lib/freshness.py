"""Freshness and coverage are separate conditions for processing a snapshot."""
READY_SCHEMA = 'date DATE, agency_id BIGINT, rows BIGINT, expected_rows DOUBLE, is_complete BOOLEAN'

def parse_summary_html(html):
    """The resource UUID is stable across changes to Polish link labels."""
    raise NotImplementedError

def source_staleness(spark, now, raw_path=None):
    raise NotImplementedError

def _documents(raw, endpoint, as_of):
    raise NotImplementedError

def snapshot_readiness(spark, endpoint, raw_path=None, as_of=None):
    """Use only the first service date of each historical publication as a baseline."""
    raise NotImplementedError
