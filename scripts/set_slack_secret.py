"""Store SLACK_WEBHOOK_URL from .env as a Databricks secret, then send a test message.

The webhook is a password-like URL: it lives only in .env (never committed) and in the
Databricks secret scope `ecom`, where notebooks read it with dbutils.secrets.get.
"""

from ecom_lakehouse.common.alerts import send_slack
from ecom_lakehouse.common.config import require
from ecom_lakehouse.common.databricks import client

SCOPE, KEY = "ecom", "slack_webhook_url"


def main() -> None:
    url = require("SLACK_WEBHOOK_URL")
    w = client()
    if SCOPE not in [s.name for s in w.secrets.list_scopes()]:
        w.secrets.create_scope(SCOPE)
    w.secrets.put_secret(SCOPE, KEY, string_value=url)
    print(f"Saved the webhook as Databricks secret {SCOPE}/{KEY}")
    send_slack(":white_check_mark: ecom-lakehouse alerts are connected.", url)
    print("Test message sent. Check your Slack channel.")


if __name__ == "__main__":
    main()
