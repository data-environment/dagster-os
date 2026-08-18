from dataclasses import dataclass, field

from sqlalchemy import create_engine
from sqlalchemy.engine import Engine

from workflow.shared.settings import settings


@dataclass
class RedshiftConnection:
    engine: Engine = field(init=False)

    def __post_init__(self) -> None:
        # create_engine() não conecta na construção — seguro em import-time
        # mesmo sem credenciais reais ainda.
        url = (
            f"postgresql+psycopg2://{settings.redshift_user}:{settings.redshift_pass}"
            f"@{settings.redshift_host}:{settings.redshift_port}/{settings.redshift_database}"
        )
        self.engine = create_engine(url)
