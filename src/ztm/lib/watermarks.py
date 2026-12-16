"""Keep independent state stores for event-time aggregation and duplicate suppression."""

def windowed_delay_by_route(stream_df, watermark='2 minutes', window='5 minutes'):
    raise NotImplementedError

def deduplicate_positions(stream_df, watermark='2 minutes'):
    raise NotImplementedError
