from ztm.lib import cdf


def scd2_from_cdf(spark, bronze_path, starting_version):
    return cdf.scd2_from_cdf(spark, bronze_path, starting_version)


def late_arriving_member(dim, nk):
    return cdf.late_arriving_member(dim, nk)


def backfill_member(dim, member):
    return cdf.backfill_member(dim, member)


def expire_missing_members(spark, target, complete_snapshot, effective_date):
    return cdf.expire_missing_members(spark, target, complete_snapshot, effective_date)
