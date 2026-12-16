"""Build history from a Delta log of complete publication snapshots."""

def scd2_from_cdf(spark, bronze_path, starting_version):
    raise NotImplementedError

def late_arriving_member(dim, nk):
    """Only add a stub when this member has no current version."""
    raise NotImplementedError

def backfill_member(dim, member):
    """Remove temporary attributes, then recalculate boundaries in effective order."""
    raise NotImplementedError

def expire_missing_members(spark, target, complete_snapshot, effective_date):
    raise NotImplementedError
