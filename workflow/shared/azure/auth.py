from dataclasses import dataclass

import msal

from workflow.shared.settings import settings


@dataclass
class AzureAuth:
    def _build_app(self) -> msal.ConfidentialClientApplication:
        # Ao contrário de boto3/SQLAlchemy, o MSAL valida a authority URL já
        # na construção (levanta ValueError com tenant_id vazio) — por isso
        # o app só é montado aqui dentro, no primeiro get_token(), não em
        # __post_init__/import-time, para não quebrar o import com .env vazio.
        return msal.ConfidentialClientApplication(
            client_id=settings.azure_client_id,
            client_credential=settings.azure_client_secret,
            authority=f"https://login.microsoftonline.com/{settings.azure_tenant_id}",
        )

    def get_token(self) -> str:
        app = self._build_app()
        result = app.acquire_token_for_client(scopes=["https://graph.microsoft.com/.default"])
        if "access_token" not in result:
            raise RuntimeError(
                f"Falha ao obter token Azure AD: {result.get('error_description', result)}"
            )
        return result["access_token"]
