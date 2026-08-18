import re
from datetime import date, datetime
from decimal import Decimal
from typing import get_args

import pandas as pd
from dagster import get_dagster_logger

from workflow.pipeline_positivador.contracts import positivador as contract
from workflow.shared.file_types import from_contract_format
from workflow.shared.settings import settings

logger = get_dagster_logger()


def _get_file_date(file_name: str) -> date:
    match = re.search(r"(\d{8})", file_name)
    return datetime.strptime(match.group(1), "%Y%m%d").date()


def _sanitize_for_pydantic(df: pd.DataFrame) -> list[dict]:
    return df.astype(object).where(pd.notnull(df), None).to_dict(orient="records")


def _decimal_field_aliases(schema: type) -> set[str]:
    aliases = set()
    for name, info in schema.model_fields.items():
        if info.annotation is Decimal or Decimal in get_args(info.annotation):
            aliases.add(info.alias or name)
    return aliases


def _normalize_brazilian_decimals(records: list[dict], decimal_fields: set[str]) -> None:
    """Bronze vem em formato BR ('1.234,56'); data_contracts não normaliza antes do Decimal()."""
    for record in records:
        for field in decimal_fields:
            value = record.get(field)
            if isinstance(value, str) and "," in value:
                record[field] = value.replace(".", "").replace(",", ".")


def parse_bronze(df_raw: pd.DataFrame, dt_ref: date) -> pd.DataFrame:
    """Valida e normaliza o DataFrame bruto."""
    schema = contract.get_schema_for_date(dt_ref)
    records = _sanitize_for_pydantic(df_raw)
    _normalize_brazilian_decimals(records, _decimal_field_aliases(schema))
    validated = [schema(**record) for record in records]
    return pd.DataFrame([item.model_dump(by_alias=False) for item in validated])


def execute_bronze_to_silver(diff_bs: pd.DataFrame, schema: dict) -> None:
    for row in diff_bs.itertuples():
        logger.info(f"Processando arquivo {row.FileName} da bronze para a silver...")

        file_date = _get_file_date(row.FileName)
        schema_entry = contract.get_schema_entry(file_date, schema)
        bronze_file_type = from_contract_format(schema_entry["bronze_file_format"])

        df_raw = bronze_file_type.get(settings.bucket_bronze, row.Key)
        df_silver = parse_bronze(df_raw, file_date)
        contract.SILVER_FILE_FORMAT.put(df_silver, settings.bucket_silver, row.Key)
