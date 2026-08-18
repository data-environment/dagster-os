from datetime import date

from data_contracts.definitions.registry import POSITIVADOR

from workflow.shared.file_types import CSV, Parquet, from_contract_format

# --- S3 -----------------------------------------------------------

FILE = POSITIVADOR.data_ingestion.s3_ingestion.s3_file
PATH = POSITIVADOR.data_ingestion.s3_ingestion.s3_path
SILVER_FILE_FORMAT = CSV(sep=";", encoding="UTF-8")
GOLD_FILE_FORMAT = Parquet()

# --- Redshift ---------------------------------------------------------------

TABLE = POSITIVADOR.data_ingestion.redshift_ingestion.redshift_table
SCHEMA_REDSHIFT = POSITIVADOR.data_ingestion.redshift_ingestion.redshift_schema
REDSHIFT_DATABASE = POSITIVADOR.data_ingestion.redshift_ingestion.redshift_database
WRITE_MODE = POSITIVADOR.data_ingestion.redshift_ingestion.redshift_write_mode

# --- Sensor -----------------------------------------------------------------

SENSOR_INTERVAL_SECONDS = POSITIVADOR.data_ingestion.trigger.interval

# --- Versionamento ----------------------------------------------------------

SCHEMA_BY_DATE: dict[date, dict] = {
    date(2020, 1, 1): {
        "model": POSITIVADOR.schema.model,
        "bronze_file_format": POSITIVADOR.data_ingestion.s3_ingestion.inserter.expected_file_format,
    }
}


def get_schema_entry(dt_ref: date, schema: dict = SCHEMA_BY_DATE) -> dict:
    """Retorna o entry de `schema` (model + bronze_file_format) vigente pra
    dt_ref -- o de maior data-chave que seja <= dt_ref, réplica do
    ETLLayer.__get_transform_method do pipeline legado."""
    start_date = max(start for start in schema if start <= dt_ref)
    return schema[start_date]


def get_schema_for_date(dt_ref: date) -> type:
    return get_schema_entry(dt_ref)["model"]


def get_bronze_file_type_for_date(dt_ref: date) -> CSV:
    return from_contract_format(get_schema_entry(dt_ref)["bronze_file_format"])
