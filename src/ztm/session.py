import os
import re
import subprocess
import sys
from importlib.metadata import requires, version
from pathlib import Path

from ztm.config import ROOT, Settings


def check_runtime():
    import pyspark

    local = next((ROOT / ".jdk21").glob("**/Contents/Home/bin/java"), None)
    if local:
        os.environ["JAVA_HOME"] = str(local.parents[1])
    java = str(Path(os.environ["JAVA_HOME"]) / "bin/java") if "JAVA_HOME" in os.environ else "java"
    result = subprocess.check_output([java, "-version"], stderr=subprocess.STDOUT, text=True)
    if not re.search(r'version "(17|21)\.', result):
        raise RuntimeError(f"Set JAVA_HOME to JDK 21. Found {result.splitlines()[0]}")
    spark = next(r for r in requires("delta-spark") if r.startswith("pyspark"))
    expected = re.search(r"<=\s*([\d.]+)", spark)
    if not expected or expected[1] != pyspark.__version__:
        raise RuntimeError(f"Delta requires {spark}, found {pyspark.__version__}. Run make setup.")
    return result.splitlines()[0], pyspark.__version__, version("delta-spark")


def build_local_session(ui=False):
    from pyspark.sql import SparkSession

    _, _, delta = check_runtime()
    os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
    # Workers must run the driver interpreter. A conda or pyenv python3 ahead of the venv
    # on PATH otherwise raises PYTHON_VERSION_MISMATCH.
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    opts = Settings().spark | {
        "spark.jars.packages": f"io.delta:delta-spark_2.13:{delta}",
        "spark.sql.extensions": "io.delta.sql.DeltaSparkSessionExtension",
        "spark.sql.catalog.spark_catalog": "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        "spark.ui.enabled": str(ui).lower(),
        "spark.driver.memory": "2g",
    }
    return SparkSession.builder.master("local[2]").appName("ztm").config(map=opts).getOrCreate()
