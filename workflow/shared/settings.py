import os
from dataclasses import dataclass, field
from datetime import datetime

from dotenv import load_dotenv

load_dotenv(override=False)


@dataclass(frozen=True)
class Settings:
    environment: str = field(
        default_factory=lambda: os.getenv("WORKFLOW_ENVIRONMENT", "dev")
    )

    year: int = field(default_factory=lambda: datetime.now().year)
    month: int = field(default_factory=lambda: datetime.now().month)

    aws_public_key: str = field(
        default_factory=lambda: os.getenv("AWS_SERVER_PUBLIC_KEY", "")
    )
    aws_secret_key: str = field(
        default_factory=lambda: os.getenv("AWS_SERVER_SECRET_KEY", "")
    )
    aws_region: str = field(
        default_factory=lambda: os.getenv("AWS_REGION", "us-east-1")
    )
    bucket_bronze: str = field(
        default_factory=lambda: os.getenv("S3_BUCKET_BRONZE", "")
    )
    bucket_silver: str = field(
        default_factory=lambda: os.getenv("S3_BUCKET_SILVER", "")
    )
    bucket_gold: str = field(default_factory=lambda: os.getenv("S3_BUCKET_GOLD", ""))

    redshift_host: str = field(default_factory=lambda: os.getenv("REDSHIFT_HOST", ""))
    redshift_port: str = field(
        default_factory=lambda: os.getenv("REDSHIFT_PORT", "5439")
    )
    redshift_user: str = field(default_factory=lambda: os.getenv("REDSHIFT_USER", ""))
    redshift_pass: str = field(default_factory=lambda: os.getenv("REDSHIFT_PASS", ""))
    redshift_database: str = field(
        default_factory=lambda: os.getenv("REDSHIFT_DATABASE", "dw")
    )

    azure_client_id: str = field(
        default_factory=lambda: os.getenv("AZURE_CLIENT_ID", "")
    )
    azure_client_secret: str = field(
        default_factory=lambda: os.getenv("AZURE_CLIENT_SECRET", "")
    )
    azure_tenant_id: str = field(
        default_factory=lambda: os.getenv("AZURE_TENANT_ID", "")
    )
    mail_sender_address: str = field(
        default_factory=lambda: os.getenv(
            "MAIL_SENDER_ADDRESS", "dw@investsmart.com.br"
        )
    )

    positivador_notify_to: str = field(
        default_factory=lambda: os.getenv("POSITIVADOR_NOTIFY_TO", "")
    )
    positivador_notify_cc: str = field(
        default_factory=lambda: os.getenv("POSITIVADOR_NOTIFY_CC", "")
    )

    slack_webhook_url: str = field(
        default_factory=lambda: os.getenv("SLACK_WEBHOOK_URL", "")
    )

    @property
    def is_prod(self) -> bool:
        return self.environment == "prod"


settings = Settings()
