def ingest_new_files(spark, raw_glob, bronze_path):
    from ztm.lib import ingestion

    return ingestion.ingest_new_files(spark, raw_glob, bronze_path)
