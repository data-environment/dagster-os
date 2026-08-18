from dataclasses import dataclass, field
from io import BytesIO

import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq

from workflow.shared.aws.s3.connection import S3Connection


@dataclass
class S3Client:
    connection: S3Connection = field(default_factory=S3Connection)

    def list_files(self, prefix: str, bucket: str) -> dict:
        """Pagina list_objects_v2 e devolve {"KeyCount": n, "Contents": [...]}."""
        contents: list[dict] = []
        paginator = self.connection.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=bucket, Prefix=prefix):
            contents.extend(page.get("Contents", []))
        return {"KeyCount": len(contents), "Contents": contents}

    def get_csv(self, bucket: str, key: str, **read_csv_kwargs) -> pd.DataFrame:
        obj = self.connection.client.get_object(Bucket=bucket, Key=key)
        return pd.read_csv(BytesIO(obj["Body"].read()), **read_csv_kwargs)

    def put_csv(
        self,
        df: pd.DataFrame,
        bucket: str,
        key: str,
        sep: str = ",",
        encoding: str = "UTF-8",
        errors: str = "strict",
    ) -> None:
        buffer = BytesIO()
        df.to_csv(buffer, index=False, sep=sep, encoding=encoding, errors=errors)
        buffer.seek(0)
        self.connection.client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

    def get_parquet(self, bucket: str, key: str) -> pd.DataFrame:
        obj = self.connection.client.get_object(Bucket=bucket, Key=key)
        return pd.read_parquet(BytesIO(obj["Body"].read()))

    def put_parquet(self, df: pd.DataFrame, bucket: str, key: str, schema: pa.Schema | None = None) -> None:
        table = pa.Table.from_pandas(df, schema=schema, preserve_index=False)
        buffer = BytesIO()
        pq.write_table(table, buffer)
        buffer.seek(0)
        self.connection.client.put_object(Bucket=bucket, Key=key, Body=buffer.getvalue())

    def get_parquet_schema(self, bucket: str, key: str) -> pa.Schema:
        obj = self.connection.client.get_object(Bucket=bucket, Key=key)
        return pq.read_schema(BytesIO(obj["Body"].read()))
