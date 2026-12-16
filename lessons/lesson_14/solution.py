def scd2_from_cdf(spark, bronze_path, starting_version):
    raise NotImplementedError

def late_arriving_member(dim, nk):
    raise NotImplementedError

def backfill_member(dim, member):
    raise NotImplementedError

def expire_missing_members(spark, target, complete_snapshot, effective_date):
    raise NotImplementedError
