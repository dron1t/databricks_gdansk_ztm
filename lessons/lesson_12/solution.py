from ztm.lib import evolution, quality


def with_rescued_data(df, contract):
    return quality.with_rescued_data(df, contract)


def quarantine_failures(df):
    return quality.quarantine_failures(df)


def evolve_bronze(spark, path, new_df, policy="strict"):
    return evolution.evolve_bronze(spark, path, new_df, policy)


def compare_gps_versions(v1, v2):
    return evolution.compare_gps_versions(v1, v2)
