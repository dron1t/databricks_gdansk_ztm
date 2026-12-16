from tempfile import TemporaryDirectory

from ztm.session import build_local_session, check_runtime

if __name__ == "__main__":
    print(*check_runtime())
    spark = build_local_session()
    try:
        with TemporaryDirectory() as path:
            df = spark.range(1)
            df.write.format("delta").save(path)
            if df.collect() != spark.read.format("delta").load(path).collect():
                raise RuntimeError("Delta round trip failed")
            print("Spark + Delta OK")
    finally:
        spark.stop()
