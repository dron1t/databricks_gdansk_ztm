"""Quality checks that apply before writing any Delta layer."""

from pyspark.sql import functions as F
from pyspark.sql.types import ArrayType, MapType, NullType, StructType


def has_void_type(dtype):
    if isinstance(dtype, StructType):
        return any(has_void_type(field.dataType) for field in dtype)
    if isinstance(dtype, ArrayType):
        return has_void_type(dtype.elementType)
    if isinstance(dtype, MapType):
        return has_void_type(dtype.keyType) or has_void_type(dtype.valueType)
    return isinstance(dtype, NullType)


def with_rescued_data(df, contract):
    """Conform flat wire fields and preserve unexpected or unparseable values as JSON."""
    casted = []
    rescue = []
    for name in df.columns:
        raw = F.col(name)
        if name in contract:
            value = raw.try_cast(contract[name])
            casted.append(value.alias(name))
            rescue.append(F.when(value.isNull(), raw).alias(name))
        else:
            rescue.append(raw.alias(name))
    for name, dtype in contract.items():
        if name not in df.columns:
            casted.append(F.lit(None).cast(dtype).alias(name))
    encoded = F.to_json(F.struct(*rescue), {"ignoreNullFields": "true"})
    return df.select(*casted, F.when(encoded != "{}", encoded).alias("_rescued_data"))


def quarantine_failures(df):
    failed = F.col("_rescued_data").isNotNull()
    return df.filter(~failed), df.filter(failed)
