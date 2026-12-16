def with_rescued_data(df, contract):
    raise NotImplementedError

def quarantine_failures(df):
    raise NotImplementedError

def evolve_bronze(spark, path, new_df, policy='strict'):
    raise NotImplementedError

def compare_gps_versions(v1, v2):
    raise NotImplementedError
