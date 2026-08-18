from workflow.pipeline_positivador.contracts.positivador import SCHEMA_REDSHIFT, TABLE
from workflow.shared.aws.redshift.client import RedshiftClient
from workflow.shared.settings import settings


def execute_gold_to_redshift(gold_keys: list[str], redshift: RedshiftClient) -> int:
    """Carrega arquivos Gold (Parquet) no Redshift via staging table + COPY,
    insert-only (write_mode validado em contract.py). Staging criada via
    `LIKE {tabela}` (assume que a tabela de destino já existe --
    responsabilidade de migration, não deste pipeline).

    Consequência deliberada do insert-only: reprocessar um arquivo Gold cujo
    dt_ref já foi carregado duplica linhas -- não há branch de update/delete
    como no pipeline original.
    """
    total_inserted = 0
    staging_table = redshift.create_staging_table(SCHEMA_REDSHIFT, TABLE)
    try:
        for key in gold_keys:
            s3_path = f"s3://{settings.bucket_gold}/{key}"
            redshift.copy_into_staging(SCHEMA_REDSHIFT, staging_table, s3_path)
            total_inserted += redshift.insert_from_staging(
                SCHEMA_REDSHIFT, TABLE, staging_table
            )
    finally:
        redshift.drop_table(SCHEMA_REDSHIFT, staging_table)
    return total_inserted
