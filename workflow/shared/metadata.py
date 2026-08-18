import pandas as pd
from dagster import MetadataValue


def metadata_dataframe(df: pd.DataFrame) -> dict:
    """Metadados padrão para Output(df, metadata=metadata_dataframe(df)).

    Nunca devolva um DataFrame nu num Output — sem isso ele aparece ilegível
    na UI do Dagster.
    """
    if df.empty:
        preview = MetadataValue.text("(vazio)")
    else:
        preview = MetadataValue.md(df.head(10).to_markdown())

    return {
        "num_rows": MetadataValue.int(len(df)),
        "columns": MetadataValue.text(", ".join(map(str, df.columns))),
        "preview": preview,
    }
