from pyspark.sql.types import ArrayType, MapType, NullType, StructType


def assert_no_void_type(dtype):
    if hasattr(dtype, "schema"):
        dtype = dtype.schema
    assert not isinstance(dtype, NullType)
    if isinstance(dtype, StructType):
        for f in dtype:
            assert_no_void_type(f.dataType)
    elif isinstance(dtype, ArrayType):
        assert_no_void_type(dtype.elementType)
    elif isinstance(dtype, MapType):
        assert_no_void_type(dtype.keyType)
        assert_no_void_type(dtype.valueType)


def assert_schema_conforms(df, schema):
    assert df.schema == schema
    assert_no_void_type(df.schema)
