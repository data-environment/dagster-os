from dataclasses import dataclass, field

import requests

from workflow.shared.azure.auth import AzureAuth
from workflow.shared.settings import settings


@dataclass
class Mail:
    auth: AzureAuth = field(default_factory=AzureAuth)
    sender_email: str = field(default_factory=lambda: settings.mail_sender_address)

    def send(
        self,
        to: list[str],
        subject: str,
        html: str,
        cc: list[str] | None = None,
        attachments: list[dict] | None = None,
    ) -> None:
        token = self.auth.get_token()
        message: dict = {
            "message": {
                "subject": subject,
                "body": {"contentType": "HTML", "content": html},
                "toRecipients": [{"emailAddress": {"address": addr}} for addr in to],
            }
        }
        if cc:
            message["message"]["ccRecipients"] = [{"emailAddress": {"address": addr}} for addr in cc]
        if attachments:
            message["message"]["attachments"] = attachments

        response = requests.post(
            f"https://graph.microsoft.com/v1.0/users/{self.sender_email}/sendMail",
            headers={"Authorization": f"Bearer {token}", "Content-Type": "application/json"},
            json=message,
            timeout=30,
        )
        response.raise_for_status()
