"""Quality checks that apply before writing any Delta layer."""

def has_void_type(dtype):
    raise NotImplementedError

def with_rescued_data(df, contract):
    """Conform flat wire fields and preserve unexpected or unparseable values as JSON."""
    raise NotImplementedError

def quarantine_failures(df):
    raise NotImplementedError
