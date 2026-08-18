from dataclasses import dataclass, field

import requests

from workflow.shared.settings import settings


@dataclass
class Slack:
    webhook_url: str = field(default_factory=lambda: settings.slack_webhook_url)

    def send(self, text: str) -> bool:
        if not self.webhook_url:
            return False
        response = requests.post(self.webhook_url, json={"text": text}, timeout=10)
        return response.ok
