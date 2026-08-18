import pandas as pd


def silver_to_gold(df_silver: pd.DataFrame) -> pd.DataFrame:
    df = df_silver.copy()
    dt_ref = pd.to_datetime(df["dt_posicao"])
    df["id_calendario_dt_ref"] = dt_ref.dt.strftime("%Y%m%d").astype(int)
    return df
