def assert_delta_roundtrip(spark, path):
    frame = spark.range(1)
    frame.write.format("delta").save(str(path))
    assert spark.read.format("delta").load(str(path)).collect() == frame.collect()


def assert_landed(raw):
    assert any(p.stat().st_size for p in raw.glob("endpoint=*/**/*.gz"))
