import pandas as pd
from dagster import In, Nothing, Output, op

from workflow.pipeline_positivador.contracts import positivador as contract
from workflow.pipeline_positivador.src.transform_bronze_to_silver import (
    execute_bronze_to_silver,
)
from workflow.shared.aws.redshift.client import RedshiftClient
from workflow.shared.aws.s3.client import S3Client
from workflow.shared.layer import Layer, LayerUtils
from workflow.shared.metadata import metadata_dataframe

layer = Layer(contract.PATH, contract.FILE)
layer_utils = LayerUtils()
s3 = S3Client()
redshift = RedshiftClient()

# Nomes de op no Dagster não aceitam ".", mas contract.FILE ("positivador.csv")
# é o nome real do arquivo -- usamos essa versão só pra sufixar nomes de op.
_OP_SUFFIX = contract.FILE.replace(".", "_")


# --- Bronze -> Silver ---------------------------------------------------


@op(
    name=f"get_files_s3_bronze_bs_{_OP_SUFFIX}",
    description="Lista os arquivos na camada Bronze (S3).",
)
def get_files_s3_bronze_bs() -> Output:
    df = layer.get_bronze_files()
    return Output(df, metadata=metadata_dataframe(df))


@op(
    name=f"get_files_s3_silver_bs_{_OP_SUFFIX}",
    description="Lista os arquivos na camada Silver (S3).",
)
def get_files_s3_silver_bs() -> Output:
    df = layer.get_silver_files()
    return Output(df, metadata=metadata_dataframe(df))


@op(
    name=f"list_compared_files_bs_{_OP_SUFFIX}",
    description="Lista os arquivos novos ou modificados que ainda precisam ser transformados.",
)
def list_compared_files(
    objetos_bronze: pd.DataFrame, objetos_silver: pd.DataFrame
) -> Output:
    df = layer_utils.compare(objetos_bronze, objetos_silver)
    return Output(df, metadata=metadata_dataframe(df))


@op(
    name=f"transform_bronze_to_silver_{_OP_SUFFIX}",
    description="Lê cada arquivo Bronze pendente, normaliza pro schema interno vigente e grava na Silver",
)
def transform_bronze_to_silver(diff_bs: pd.DataFrame) -> Output:
    execute_bronze_to_silver(diff_bs, contract.SCHEMA_BY_DATE)
    return Output(diff_bs, metadata=metadata_dataframe(diff_bs))


# --- Silver -> Gold -------------------------------------------------------


@op(
    name=f"get_files_s3_silver_sg_{_OP_SUFFIX}",
    description="Relista a camada Silver após a escrita da etapa Bronze->Silver, pra pegar o que acabou de ser gravado.",
    ins={"start": In(dagster_type=Nothing)},
)
def get_files_s3_silver_sg() -> Output:
    df = layer.get_silver_files()
    return Output(df, metadata=metadata_dataframe(df))


@op(
    name=f"get_files_s3_gold_sg_{_OP_SUFFIX}",
    description="Lista os arquivos na camada Gold (S3), pra comparar contra a Silver.",
    ins={"start": In(dagster_type=Nothing)},
)
def get_files_s3_gold_sg() -> Output:
    df = layer.get_gold_files()
    return Output(df, metadata=metadata_dataframe(df))


# @op(
#     name=f"transform_silver_to_gold_positivador_{contract.FILE}",
#     description="Lê cada arquivo Silver pendente, aplica o enriquecimento id_calendario_dt_* e grava Parquet na Gold.",
# )
# def transform_silver_to_gold_positivador(diff_sg: pd.DataFrame) -> Output:
#     for _, row in diff_sg.iterrows():
#         df_silver = s3.get_csv(settings.bucket_silver, row["Key"])
#         df_gold = t_sg.silver_to_gold(df_silver)
#         # Gold não é particionado por ano: {ambiente}/{path}/{arquivo}.
#         gold_file = row["FileName"].rsplit(".", 1)[0] + ".parquet"
#         gold_key = f"{settings.environment}/{contract.PATH}/{gold_file}"
#         s3.put_parquet(df_gold, settings.bucket_gold, gold_key)
#     return Output(diff_sg, metadata=metadata_dataframe(diff_sg))


# # --- Gold -> Redshift ------------------------------------------------------


# @op(
#     name=f"get_files_s3_gold_gr_{contract.FILE}",
#     description="Relista a camada Gold após a escrita da etapa Silver->Gold, pra pegar o que acabou de ser gravado.",
#     ins={"start": In(dagster_type=Nothing)},
# )
# def get_files_s3_gold_gr() -> Output:
#     df = layer.get_gold_files()
#     return Output(df, metadata=metadata_dataframe(df))


# @op(
#     name=f"get_objects_redshift_gr_{contract.FILE}",
#     description="Lista os id_calendario_dt_ref já carregados no Redshift, pra saber o que falta inserir.",
#     ins={"start": In(dagster_type=Nothing)},
# )
# def get_objects_redshift_gr() -> Output:
#     # Rastreia por id_calendario_dt_ref já presente no Redshift, não por
#     # FileName -- write-mode é insert-only, então só precisamos saber quais
#     # datas de referência já foram carregadas.
#     if not redshift.table_exists(contract.SCHEMA_REDSHIFT, contract.TABLE):
#         df = pd.DataFrame(columns=["id_calendario_dt_ref"])
#     else:
#         df = redshift.get(
#             f"SELECT DISTINCT id_calendario_dt_ref FROM {contract.SCHEMA_REDSHIFT}.{contract.TABLE}"
#         )
#     return Output(df, metadata=metadata_dataframe(df))


# @op(
#     name=f"list_compared_files_gr_{contract.FILE}",
#     description="Diff Gold x Redshift: arquivos Gold cujo id_calendario_dt_ref ainda não foi carregado.",
# )
# def list_compared_files_gr(
#     objetos_gold: pd.DataFrame, objetos_redshift: pd.DataFrame
# ) -> Output:
#     df = objetos_gold.copy()
#     df["id_calendario_dt_ref"] = df["FileName"].str.extract(r"(\d{8})").astype("Int64")
#     known = (
#         set(objetos_redshift["id_calendario_dt_ref"])
#         if not objetos_redshift.empty
#         else set()
#     )
#     df = df[~df["id_calendario_dt_ref"].isin(known)].reset_index(drop=True)
#     return Output(df, metadata=metadata_dataframe(df))


# @op(
#     name=f"transform_gold_to_redshift_{contract.FILE}",
#     description="Carrega os arquivos Gold pendentes no Redshift via staging table + COPY (insert-only).",
# )
# def transform_gold_to_redshift(diff_gr: pd.DataFrame) -> Output:
#     total_inserido = redshift_load.execute_gold_to_redshift(
#         list(diff_gr["Key"]), redshift
#     )
#     return Output(
#         diff_gr,
#         metadata={**metadata_dataframe(diff_gr), "linhas_inseridas": total_inserido},
#     )
