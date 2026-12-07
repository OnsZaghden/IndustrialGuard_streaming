r"""Diagnostic : isole pourquoi le worker Python de Spark plante (etape 4 du pipeline).

Usage (venv actif, depuis la racine du projet) :
    python src\diag_worker.py                 # test normal
    python src\diag_worker.py --pythonpath    # meme test avec src\ visible des workers
"""
import os
import sys
from pathlib import Path

SRC = Path(__file__).resolve().parent
ROOT = SRC.parent

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable
os.environ.setdefault("SPARK_LOCAL_IP", "127.0.0.1")
if "--pythonpath" in sys.argv:
    os.environ["PYTHONPATH"] = str(SRC) + os.pathsep + os.environ.get("PYTHONPATH", "")
sys.path.insert(0, str(SRC))

import joblib
import numpy as np
import pandas as pd
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.sql.functions import pandas_udf
from pyspark.sql.types import DoubleType

print("Python    :", sys.executable)
print("PYTHONPATH:", os.environ.get("PYTHONPATH", "(vide)"))
import pyarrow, scipy, sklearn  # noqa: E402
print("versions  : numpy", np.__version__, "| pandas", pd.__version__,
      "| pyarrow", pyarrow.__version__, "| scipy", scipy.__version__, "| sklearn", sklearn.__version__)

spark = SparkSession.builder.master("local[1]").appName("diag_worker").getOrCreate()
spark.sparkContext.setLogLevel("ERROR")
df = spark.range(5).withColumn("x", F.col("id").cast("double"))


def run(name, fn):
    try:
        print(f"[OK]    {name} -> {fn()}")
    except Exception as exc:  # noqa: BLE001
        print(f"[ECHEC] {name} -> {str(exc).splitlines()[0][:220]}")


@pandas_udf(DoubleType())
def plus_un(s: pd.Series) -> pd.Series:
    return s + 1


run("1. pandas_udf simple (Arrow)", lambda: [r[0] for r in df.select(plus_un("x")).collect()])


@pandas_udf(DoubleType())
def avec_sklearn(s: pd.Series) -> pd.Series:
    import sklearn  # noqa: F811
    from sklearn.decomposition import PCA  # noqa: F401
    return pd.Series(np.full(len(s), 1.0))


run("2. import sklearn dans le worker", lambda: [r[0] for r in df.select(avec_sklearn("x")).collect()])

bundle = joblib.load(ROOT / "data" / "models" / "hai_pca_residual" / "model.joblib")
n_features = len(bundle["feature_cols"])
broadcast = spark.sparkContext.broadcast(bundle["detector"])


@pandas_udf(DoubleType())
def avec_modele(s: pd.Series) -> pd.Series:
    return pd.Series(broadcast.value.score_samples(np.zeros((len(s), n_features))))


run("3. modele PCA diffuse (broadcast)", lambda: [round(r[0], 4) for r in df.select(avec_modele("x")).collect()])
spark.stop()
