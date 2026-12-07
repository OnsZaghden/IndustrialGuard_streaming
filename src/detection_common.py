from pathlib import Path

from pyspark.sql.types import (
    BooleanType,
    DoubleType,
    LongType,
    StructField,
    StructType,
    TimestampType,
)

if __package__:
    from .streaming_gold_windows import KEY_SENSORS
else:
    from streaming_gold_windows import KEY_SENSORS

# ==================================================
# INDUSTRIALGUARD - ELEMENTS COMMUNS DE LA DETECTION
# Utilise par : train_pca_residual_detector.py, streaming_detect.py,
#               evaluate_detection.py
# ==================================================

BASE_DIR = Path(__file__).resolve().parent.parent

SILVER_DIR = BASE_DIR / "data" / "silver" / "hai_test1"
GOLD_DIR = BASE_DIR / "data" / "gold" / "hai_test1_window_stats"

PCA_MODEL_DIR = BASE_DIR / "data" / "models" / "hai_pca_residual"
PCA_MODEL_FILE = PCA_MODEL_DIR / "model.joblib"
PCA_METADATA_FILE = PCA_MODEL_DIR / "metrics.json"

ALERTS_DIR = BASE_DIR / "data" / "alerts" / "hai_test1_alerts"
ALERTS_CHECKPOINT_DIR = BASE_DIR / "data" / "stream_checkpoint" / "hai_test1_alerts"

# Une fenetre "complete" contient 1 mesure par seconde pendant 60 s
WINDOW_SECONDS = 60

# Marge autour d'une attaque : les fenetres proches (mais sans attaque)
# sont "ambigues" (transitoires) et exclues de l'apprentissage et de l'evaluation
MARGIN_SECONDS = 120

FEATURES = [
    f"{sensor}_{suffix}"
    for sensor in KEY_SENSORS
    for suffix in ("mean", "std", "min", "max")
]


def gold_schema() -> StructType:
    """Schema explicite des fenetres Gold (pour lire Gold comme un flux)."""
    return StructType(
        [
            StructField("window_start", TimestampType(), True),
            StructField("window_end", TimestampType(), True),
            StructField("n_points", LongType(), True),
            StructField("attack_points", LongType(), True),
            StructField("has_attack", BooleanType(), True),
        ]
        + [StructField(name, DoubleType(), True) for name in FEATURES]
    )


def directory_has_files(path: Path) -> bool:
    return path.exists() and any(path.iterdir())
