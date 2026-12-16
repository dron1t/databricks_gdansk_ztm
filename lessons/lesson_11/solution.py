from ztm.lib import watermarks


def windowed_delay_by_route(stream_df, watermark="2 minutes", window="5 minutes"):
    return watermarks.windowed_delay_by_route(stream_df, watermark, window)


def deduplicate_positions(stream_df, watermark="2 minutes"):
    return watermarks.deduplicate_positions(stream_df, watermark)
