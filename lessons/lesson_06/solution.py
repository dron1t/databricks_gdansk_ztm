def parse_summary_html(html):
    from ztm.lib import freshness

    return freshness.parse_summary_html(html)


def source_staleness(spark, now, raw_path=None):
    from ztm.lib import freshness

    return freshness.source_staleness(spark, now, raw_path)


def snapshot_readiness(spark, endpoint, raw_path=None):
    from ztm.lib import freshness

    return freshness.snapshot_readiness(spark, endpoint, raw_path)
