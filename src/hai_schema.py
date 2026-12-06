from pyspark.sql.types import (
    DoubleType,
    FloatType,
    IntegerType,
    LongType,
    StringType,
    StructField,
    StructType,
    TimestampType,
)

# ==================================================
# INDUSTRIALGUARD - SCHEMA HAI (source unique de verite)
#
# Utilise par :
#   - le producer Kafka      (src/producer_hai.py)
#   - le streaming Kafka     (src/streaming_kafka.py)
#   - les controles qualite  (Bronze / Silver)
#
# Le champ "timestamp" est traite a part :
#   - dans Kafka (JSON)  -> texte "yyyy-MM-dd HH:mm:ss"
#   - dans Bronze/Silver -> TimestampType
# ==================================================

TIMESTAMP_FORMAT = "yyyy-MM-dd HH:mm:ss"
LABEL_COLUMN = "label"

_TYPES = {
    "double": DoubleType(),
    "float": FloatType(),
    "integer": IntegerType(),
    "long": LongType(),
}

# 87 colonnes (capteurs/actionneurs HAI + label), dans l'ordre du Parquet
SENSOR_COLUMNS = [
    ("P1_FCV01D", "double"),
    ("P1_FCV01Z", "double"),
    ("P1_FCV02D", "double"),
    ("P1_FCV02Z", "double"),
    ("P1_FCV03D", "double"),
    ("P1_FCV03Z", "double"),
    ("P1_FT01", "double"),
    ("P1_FT01Z", "double"),
    ("P1_FT02", "double"),
    ("P1_FT02Z", "double"),
    ("P1_FT03", "double"),
    ("P1_FT03Z", "double"),
    ("P1_LCV01D", "double"),
    ("P1_LCV01Z", "double"),
    ("P1_LIT01", "double"),
    ("P1_PCV01D", "double"),
    ("P1_PCV01Z", "double"),
    ("P1_PCV02D", "double"),
    ("P1_PCV02Z", "double"),
    ("P1_PIT01", "double"),
    ("P1_PIT01_HH", "integer"),
    ("P1_PIT02", "double"),
    ("P1_PP01AD", "integer"),
    ("P1_PP01AR", "integer"),
    ("P1_PP01BD", "integer"),
    ("P1_PP01BR", "integer"),
    ("P1_PP02D", "integer"),
    ("P1_PP02R", "integer"),
    ("P1_PP04", "double"),
    ("P1_PP04D", "integer"),
    ("P1_PP04SP", "double"),
    ("P1_SOL01D", "integer"),
    ("P1_SOL03D", "integer"),
    ("P1_STSP", "integer"),
    ("P1_TIT01", "double"),
    ("P1_TIT02", "double"),
    ("P1_TIT03", "double"),
    ("P2_24Vdc", "double"),
    ("P2_ATSW_Lamp", "integer"),
    ("P2_AutoGO", "integer"),
    ("P2_AutoSD", "double"),
    ("P2_Emerg", "integer"),
    ("P2_MASW", "integer"),
    ("P2_MASW_Lamp", "integer"),
    ("P2_ManualGO", "integer"),
    ("P2_ManualSD", "double"),
    ("P2_OnOff", "integer"),
    ("P2_RTR", "integer"),
    ("P2_SCO", "integer"),
    ("P2_SCST", "double"),
    ("P2_SIT01", "integer"),
    ("P2_TripEx", "integer"),
    ("P2_VIBTR01", "double"),
    ("P2_VIBTR02", "double"),
    ("P2_VIBTR03", "double"),
    ("P2_VIBTR04", "double"),
    ("P2_VT01", "double"),
    ("P2_VTR01", "integer"),
    ("P2_VTR02", "integer"),
    ("P2_VTR03", "integer"),
    ("P2_VTR04", "integer"),
    ("P3_FIT01", "integer"),
    ("P3_LCP01D", "integer"),
    ("P3_LCV01D", "integer"),
    ("P3_LH01", "integer"),
    ("P3_LIT01", "integer"),
    ("P3_LL01", "integer"),
    ("P3_PIT01", "integer"),
    ("P4_HT_FD", "double"),
    ("P4_HT_PO", "double"),
    ("P4_HT_PS", "double"),
    ("P4_LD", "double"),
    ("P4_ST_FD", "double"),
    ("P4_ST_GOV", "integer"),
    ("P4_ST_LD", "double"),
    ("P4_ST_PO", "double"),
    ("P4_ST_PS", "double"),
    ("P4_ST_PT01", "integer"),
    ("P4_ST_TT01", "integer"),
    ("x1001_05_SETPOINT_OUT", "double"),
    ("x1001_15_ASSIGN_OUT", "double"),
    ("x1002_07_SETPOINT_OUT", "double"),
    ("x1002_08_SETPOINT_OUT", "double"),
    ("x1003_10_SETPOINT_OUT", "double"),
    ("x1003_18_SETPOINT_OUT", "double"),
    ("x1003_24_SUM_OUT", "double"),
    ("label", "integer"),
]


def _fields():
    return [StructField(name, _TYPES[kind], True) for name, kind in SENSOR_COLUMNS]


def kafka_json_schema() -> StructType:
    """Schema du message JSON lu dans Kafka (timestamp en texte)."""
    return StructType([StructField("timestamp", StringType(), True)] + _fields())


def bronze_schema() -> StructType:
    """Schema des donnees Bronze/Silver (timestamp type)."""
    return StructType([StructField("timestamp", TimestampType(), True)] + _fields())


ALL_COLUMNS = ["timestamp"] + [name for name, _ in SENSOR_COLUMNS]
