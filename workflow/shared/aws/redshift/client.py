from dataclasses import dataclass, field

import pandas as pd
from sqlalchemy import text

from workflow.shared.aws.redshift.connection import RedshiftConnection
from workflow.shared.settings import settings


@dataclass
class RedshiftClient:
    connection: RedshiftConnection = field(default_factory=RedshiftConnection)

    def get(self, sql: str) -> pd.DataFrame:
        return pd.read_sql_query(sql, self.connection.engine)

    def execute(self, sql: str) -> None:
        with self.connection.engine.begin() as conn:
            conn.execute(text(sql))

    def table_exists(self, schema: str, table: str) -> bool:
        query = f"""
            SELECT EXISTS (
                SELECT 1 FROM information_schema.tables
                WHERE table_schema = '{schema}' AND table_name = '{table}'
            ) AS exists_flag
        """
        return bool(self.get(query)["exists_flag"].iloc[0])

    def count_rows(self, schema: str, table: str, where: str | None = None) -> int:
        query = f"SELECT COUNT(*) AS contagem FROM {schema}.{table}"
        if where:
            query += f" WHERE {where}"
        return int(self.get(query)["contagem"].iloc[0])

    def delete(self, schema: str, table: str, where: str) -> None:
        self.execute(f"DELETE FROM {schema}.{table} WHERE {where}")

    # --- padrão staging table + COPY (recomendado por aa.md em vez de to_sql) ---

    def create_staging_table(self, schema: str, table: str, staging_suffix: str = "_stg") -> str:
        """Staging criada via `LIKE {table}` — assume que a tabela de destino
        já existe (responsabilidade de migration, não deste pipeline), o que
        evita ter que inferir/mapear tipos Redshift a partir do schema Arrow
        do Parquet."""
        staging_table = f"{table}{staging_suffix}"
        self.execute(f"DROP TABLE IF EXISTS {schema}.{staging_table}")
        self.execute(f"CREATE TABLE {schema}.{staging_table} (LIKE {schema}.{table}) DISTSTYLE EVEN")
        return staging_table

    def copy_into_staging(self, schema: str, staging_table: str, s3_path: str) -> None:
        self.execute(f"TRUNCATE {schema}.{staging_table}")
        self.execute(
            f"""
            COPY {schema}.{staging_table}
            FROM '{s3_path}'
            CREDENTIALS 'aws_access_key_id={settings.aws_public_key};aws_secret_access_key={settings.aws_secret_key}'
            FORMAT AS PARQUET
            """
        )

    def insert_from_staging(self, schema: str, table: str, staging_table: str) -> int:
        before = self.count_rows(schema, table)
        self.execute(f"INSERT INTO {schema}.{table} SELECT * FROM {schema}.{staging_table}")
        after = self.count_rows(schema, table)
        return after - before

    def drop_table(self, schema: str, table: str) -> None:
        self.execute(f"DROP TABLE IF EXISTS {schema}.{table}")
