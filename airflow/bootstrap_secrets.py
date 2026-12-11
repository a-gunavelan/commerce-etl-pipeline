"""Generate local Airflow credentials in the root .env without overwriting them."""
from __future__ import annotations

import base64
import os
import re
import secrets
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ENV_FILE = ROOT / ".env"


def has_nonempty_value(text: str, key: str) -> bool:
    match = re.search(rf"(?m)^[ \t]*{re.escape(key)}[ \t]*=[ \t]*(.*?)[ \t]*$", text)
    return bool(match and match.group(1).strip().strip('"').strip("'"))


def main() -> None:
    if not ENV_FILE.exists():
        raise SystemExit("Root .env is missing. Create it from .env.example first.")

    text = ENV_FILE.read_text(encoding="utf-8")
    generated = {
        "AIRFLOW_UID": str(os.getuid() if hasattr(os, "getuid") else 50000),
        "AIRFLOW_META_PASSWORD": secrets.token_hex(32),
        "AIRFLOW_ADMIN_USERNAME": "etl_admin",
        "AIRFLOW_ADMIN_EMAIL": "etl-admin@example.local",
        "AIRFLOW_ADMIN_PASSWORD": secrets.token_urlsafe(32),
        "AIRFLOW_ADMIN_FIRSTNAME": "ETL",
        "AIRFLOW_ADMIN_LASTNAME": "Administrator",
        "AIRFLOW_FERNET_KEY": base64.urlsafe_b64encode(secrets.token_bytes(32)).decode("ascii"),
        "AIRFLOW_JWT_SECRET": secrets.token_urlsafe(64),
        "AIRFLOW_API_SECRET_KEY": secrets.token_urlsafe(48),
    }

    additions: list[str] = []
    for key, value in generated.items():
        if not has_nonempty_value(text, key):
            # Replace an empty assignment if one exists; otherwise append.
            pattern = rf"(?m)^[ \t]*{re.escape(key)}[ \t]*=[ \t]*.*$"
            if re.search(pattern, text):
                text = re.sub(pattern, f"{key}={value}", text, count=1)
            else:
                if text and not text.endswith("\n"):
                    text += "\n"
                text += f"{key}={value}\n"
            additions.append(key)

    ENV_FILE.write_text(text, encoding="utf-8")
    ENV_FILE.chmod(0o600)
    print("Generated missing Airflow settings: " + (", ".join(additions) if additions else "none; existing values preserved"))
    print("Root .env permissions set to 0600. Do not commit or share this file.")


if __name__ == "__main__":
    main()