from dataclasses import dataclass, field

import pandas as pd

from workflow.shared.aws.s3.client import S3Client
from workflow.shared.settings import settings

_EMPTY_COLUMNS = ["Key", "LastModified", "FileName", "ano"]


@dataclass
class Layer:
    """Lista arquivos por camada (Bronze/Silver/Gold) e devolve um DataFrame
    normalizado [Key, LastModified, FileName, ano] pronto para diff via
    LayerUtils.compare().

    Convenção de key: Bronze/Silver são particionados por ano
    (`{ambiente}/{path}/year={ano}/{arquivo}`); Gold não é
    (`{ambiente}/{path}/{arquivo}`). Se o mês corrente for <= 3, a busca em
    Bronze/Silver também inclui o prefixo do ano anterior (rollover de virada
    de ano).
    """

    path: str
    file: str
    s3_client: S3Client = field(default_factory=S3Client)

    def get_bronze_files(self) -> pd.DataFrame:
        return self._get_partitioned_files(settings.bucket_bronze)

    def get_silver_files(self) -> pd.DataFrame:
        return self._get_partitioned_files(settings.bucket_silver)

    def get_gold_files(self) -> pd.DataFrame:
        prefix = f"{settings.environment}/{self.path}/"
        return self._get_files(settings.bucket_gold, prefix, ano=None)

    def _get_partitioned_files(self, bucket: str) -> pd.DataFrame:
        years = [settings.year]
        if settings.month <= 3:
            years.append(settings.year - 1)

        frames = [
            self._get_files(bucket, f"{settings.environment}/{self.path}/year={year}/", ano=year)
            for year in years
        ]
        return pd.concat(frames, ignore_index=True)

    def _get_files(self, bucket: str, prefix: str, ano: int | None) -> pd.DataFrame:
        contents = self.s3_client.list_files(prefix, bucket)["Contents"]
        if not contents:
            return pd.DataFrame(columns=_EMPTY_COLUMNS)

        df = pd.DataFrame(contents)[["Key", "LastModified"]]
        df["FileName"] = df["Key"].str.rsplit("/", n=1).str[-1]
        df["ano"] = ano
        return df


class LayerUtils:
    def compare(self, df_files_first_layer: pd.DataFrame, df_files_second_layer: pd.DataFrame) -> pd.DataFrame:
        """Merge por FileName: marca "novo" (ausente no destino) ou
        "modificado" (LastModified mais recente na origem)."""
        merged = df_files_first_layer.merge(
            df_files_second_layer[["FileName", "LastModified"]],
            on="FileName",
            how="left",
            suffixes=("", "_dest"),
        )
        is_new = merged["LastModified_dest"].isna()
        is_modified = ~is_new & (merged["LastModified"] > merged["LastModified_dest"])
        return merged.loc[is_new | is_modified].drop(columns=["LastModified_dest"]).reset_index(drop=True)

    def compare_with_redshift(self, df_layer: pd.DataFrame, df_redshift: pd.DataFrame) -> pd.DataFrame:
        """Mesma ideia de compare(), mas marcando tipo em {"insert", "update"}."""
        merged = df_layer.merge(
            df_redshift[["FileName"]], on="FileName", how="left", indicator=True
        )
        merged["tipo"] = merged["_merge"].map({"left_only": "insert", "both": "update"})
        return merged[["Key", "tipo"]].reset_index(drop=True)
