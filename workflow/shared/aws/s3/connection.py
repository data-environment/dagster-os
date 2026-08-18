from dataclasses import dataclass, field

import boto3

from workflow.shared.settings import settings


@dataclass
class S3Connection:
    client: "boto3.client" = field(init=False)

    def __post_init__(self) -> None:
        # boto3.client() não faz chamada de rede na construção — seguro
        # instanciar em import-time mesmo sem credenciais reais ainda.
        self.client = boto3.client(
            "s3",
            aws_access_key_id=settings.aws_public_key,
            aws_secret_access_key=settings.aws_secret_key,
            region_name=settings.aws_region,
        )
