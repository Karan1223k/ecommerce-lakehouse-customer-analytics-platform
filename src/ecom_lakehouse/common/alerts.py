"""Send alerts to Slack through an incoming webhook (free).

If no webhook is configured, the message is printed instead, so the pipeline never breaks
because alerting isn't set up.
"""

import os

import requests


def send_slack(text: str, webhook_url: str | None = None, timeout: int = 10) -> bool:
    """Post a message. Returns True if it was sent to Slack."""
    url = webhook_url or os.getenv("SLACK_WEBHOOK_URL")
    if not url:
        print(f"[alert, Slack not configured]\n{text}")
        return False
    resp = requests.post(url, json={"text": text}, timeout=timeout)
    resp.raise_for_status()
    return True


def format_dq_message(results, title: str, run_url: str | None = None, limit: int = 15) -> str:
    """Slack text for a quality run: failures first, then warnings."""
    icon = {"fail": ":red_circle:", "warn": ":large_yellow_circle:"}
    flagged = sorted(
        (r for r in results if r.status in icon), key=lambda r: (r.status != "fail", r.run_date)
    )
    lines = [title]
    for r in flagged[:limit]:
        lines.append(f"{icon[r.status]} {r.run_date} `{r.check_name}`: {r.details or r.status}")
    if len(flagged) > limit:
        lines.append(f"...and {len(flagged) - limit} more")
    if run_url:
        lines.append(f"<{run_url}|Open the run>")
    return "\n".join(lines)
