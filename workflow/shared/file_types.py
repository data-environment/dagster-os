"""I/O de arquivos por formato (CSV, Parquet), lidos e gravados no S3.

Espelha `utils.class_file_types` do pipeline legado
(dagster-orchestration-system/xp): cada formato carrega sua própria
configuração de leitura/escrita (separador, encoding, schema Parquet) e sabe
ler (`.get`) e gravar (`.put`) o arquivo correspondente no S3 -- a chamada de
rede em si é delegada pro `S3Client`, que já concentra a lógica de
serialização por formato.

Contratos (ex.: `pipeline_positivador/contracts/positivador.py`) usam essas
classes pra declarar `SILVER_FILE_FORMAT`/`GOLD_FILE_FORMAT`.
`from_contract_format` adapta o formato puramente descritivo do data-contracts
(`data_contracts.model.data_ingestion.file_format.CSV`/`XLSX` -- só guarda
separador/encoding/etc., não sabe ler nada) pra uma dessas classes, capaz de
efetivamente ler o arquivo da Bronze.
"""

from dataclasses import dataclass, field

import pandas as pd
import pyarrow as pa

from workflow.shared.aws.s3.client import S3Client


@dataclass
class CSV:
    sep: str = ","
    encoding: str = "UTF-8"
    errors: str = "strict"
    s3: S3Client = field(default_factory=S3Client, repr=False, compare=False)

    def get(self, bucket: str, key: str, dtype=str, skip_blank_lines: bool = True, **kwargs) -> pd.DataFrame:
        return self.s3.get_csv(
            bucket,
            key,
            sep=self.sep,
            encoding=self.encoding,
            dtype=dtype,
            skip_blank_lines=skip_blank_lines,
            **kwargs,
        )

    def put(self, df: pd.DataFrame, bucket: str, key: str) -> None:
        self.s3.put_csv(df, bucket, key, sep=self.sep, encoding=self.encoding, errors=self.errors)


@dataclass
class Parquet:
    schema: pa.Schema | None = None
    s3: S3Client = field(default_factory=S3Client, repr=False, compare=False)

    def get(self, bucket: str, key: str) -> pd.DataFrame:
        return self.s3.get_parquet(bucket, key)

    def put(self, df: pd.DataFrame, bucket: str, key: str) -> None:
        self.s3.put_parquet(df, bucket, key, schema=self.schema)


def from_contract_format(expected_file_format) -> CSV:
    if expected_file_format.type == "CSV":
        return CSV(sep=expected_file_format.separator, encoding=expected_file_format.encoding)
    raise ValueError(
        f"Formato de bronze '{expected_file_format.type}' ainda não é suportado por file_types."
    )
