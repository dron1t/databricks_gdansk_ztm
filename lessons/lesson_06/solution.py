def parse_summary_html(html):
    raise NotImplementedError

def source_staleness(spark, now, raw_path=None):
    raise NotImplementedError

def snapshot_readiness(spark, endpoint, raw_path=None):
    raise NotImplementedError
