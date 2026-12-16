"""Explicit contracts for additive Delta writes and evidence-based wire comparisons."""

def compare_gps_versions(v1, v2):
    raise NotImplementedError

def evolve_bronze(spark, path, new_df, policy='strict'):
    raise NotImplementedError
