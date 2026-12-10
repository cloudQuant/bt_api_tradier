"""Tradier OAuth 2.0 Bearer Token authentication, header hygiene, and credential binding.

Official Tradier authentication rules (`https://docs.tradier.com/`):
- Every Brokerage & Market Data REST request requires:
  - `Authorization: Bearer <access_token>`
  - `Accept: application/json`
- Production (`api.tradier.com`) and Sandbox (`sandbox.tradier.com`) require DISTINCT access tokens
  generated separately on `https://web.tradier.com/user/api`. Sending a sandbox token to production
  (or vice versa) triggers Apigee `keymanagement.service.InvalidAPICallAsNoApiProductMatchFound`.
- Partner OAuth 2.0 token endpoints (`/v1/oauth/accesstoken`, `/v1/oauth/refreshtoken`) use HTTP
  Basic authentication (`Authorization: Basic base64(client_id:client_secret)`).
"""

from __future__ import annotations

import base64
import hmac
import os
import re
from typing import Any

from bt_api_base.adapter.auth import RequestSignerPort, SignedRequestParts
from bt_api_base.adapter.security import (
    CredentialBinding,
    CredentialSlotSpec,
    extract_credentials_from_kwargs,
)
from bt_api_base.contracts.errors import ContractError, WriteAdmissionDeniedError

from bt_api_tradier.environment import TradierEnvironment

_CONTROL_OR_SPACE_RE = re.compile(r"[\s\x00-\x1f\x7f]")

TRADIER_CREDENTIAL_SLOTS: tuple[CredentialSlotSpec, ...] = (
    CredentialSlotSpec(
        "access_token",
        ("api_key", "public_key", "token", "bearer_token"),
        secret=True,
    ),
    CredentialSlotSpec(
        "refresh_token",
        (),
        secret=True,
    ),
    CredentialSlotSpec(
        "client_id",
        ("app_id", "oauth_client_id"),
        secret=False,
    ),
    CredentialSlotSpec(
        "client_secret",
        ("api_secret", "private_key", "secret", "oauth_client_secret"),
        secret=True,
    ),
    CredentialSlotSpec(
        "account_id",
        ("account_number", "user_id"),
        secret=False,
    ),
)

__all__ = [
    "TRADIER_CREDENTIAL_SLOTS",
    "TradierBearerSigner",
    "build_auth_headers",
    "build_oauth_basic_headers",
    "extract_tradier_credentials",
    "normalize_bearer_token",
    "resolve_access_token_from_binding",
    "resolve_account_id_from_binding",
    "verify_oauth_state",
]


def normalize_bearer_token(raw_token: str | None) -> str:
    """Strip optional `Bearer ` prefix and reject empty, whitespace, or CR/LF-injected tokens."""
    if raw_token is None:
        raise WriteAdmissionDeniedError("[TRADIER] Missing access_token for Bearer authentication")
    cleaned = str(raw_token).strip()
    if cleaned.lower().startswith("bearer "):
        cleaned = cleaned[7:].strip()
    if not cleaned:
        raise WriteAdmissionDeniedError("[TRADIER] Tradier access_token must not be empty")
    if _CONTROL_OR_SPACE_RE.search(cleaned):
        raise ContractError(
            "[TRADIER] Tradier access_token contains forbidden whitespace or control characters"
        )
    return cleaned


def resolve_access_token_from_binding(binding: CredentialBinding | None) -> str | None:
    """Return normalized Bearer access token from `CredentialBinding` if present."""
    if binding is None:
        return None
    raw = binding.extra_secrets.get("access_token") or binding.api_key
    if raw is None or not str(raw).strip():
        return None
    return normalize_bearer_token(str(raw))


def resolve_account_id_from_binding(binding: CredentialBinding | None) -> str | None:
    """Return configured Tradier `account_id` from `CredentialBinding.public_metadata`."""
    if binding is None:
        return None
    acct = binding.public_metadata.get("account_id")
    if acct is None:
        return None
    cleaned = str(acct).strip()
    if not cleaned:
        return None
    if _CONTROL_OR_SPACE_RE.search(cleaned) or "/" in cleaned or "?" in cleaned:
        raise ContractError(f"[TRADIER] Invalid Tradier account_id format: {cleaned!r}")
    return cleaned


def build_auth_headers(*, access_token: str) -> dict[str, str]:
    """Build Tradier REST headers (`Authorization: Bearer <token>`, `Accept: application/json`)."""
    token = normalize_bearer_token(access_token)
    return {
        "Authorization": f"Bearer {token}",
        "Accept": "application/json",
    }


def build_oauth_basic_headers(*, client_id: str, client_secret: str) -> dict[str, str]:
    """Build HTTP Basic headers for Partner OAuth `/oauth/accesstoken` & `/oauth/refreshtoken`."""
    cid = str(client_id or "").strip()
    csec = str(client_secret or "").strip()
    if not cid or not csec:
        raise WriteAdmissionDeniedError(
            "[TRADIER] Partner OAuth token exchange requires non-empty client_id and client_secret"
        )
    if ":" in cid or _CONTROL_OR_SPACE_RE.search(cid) or _CONTROL_OR_SPACE_RE.search(csec):
        raise ContractError("[TRADIER] Invalid characters in OAuth client_id or client_secret")
    encoded = base64.b64encode(f"{cid}:{csec}".encode("ascii")).decode("ascii")
    return {
        "Authorization": f"Basic {encoded}",
        "Accept": "application/json",
    }


def verify_oauth_state(expected_state: object, received_state: object) -> bool:
    """Constant-time OAuth 2.0 `state` callback verification via `hmac.compare_digest`."""
    if not isinstance(expected_state, str) or not isinstance(received_state, str):
        return False
    if _CONTROL_OR_SPACE_RE.search(expected_state) or _CONTROL_OR_SPACE_RE.search(received_state):
        return False
    exp_clean = expected_state.strip()
    rec_clean = received_state.strip()
    if not exp_clean or not rec_clean:
        return False
    return hmac.compare_digest(exp_clean.encode("utf-8"), rec_clean.encode("utf-8"))


def extract_tradier_credentials(
    kwargs: dict[str, Any],
    *,
    environment: TradierEnvironment,
    allow_env_fallback: bool = False,
) -> CredentialBinding:
    """Pop Tradier credential slots from `kwargs` with strict sandbox vs live env-var isolation."""
    binding = extract_credentials_from_kwargs(
        "TRADIER",
        kwargs,
        slot_specs=TRADIER_CREDENTIAL_SLOTS,
    )
    token = resolve_access_token_from_binding(binding)
    account_id = resolve_account_id_from_binding(binding)
    refresh_token = binding.extra_secrets.get("refresh_token")
    client_secret = binding.extra_secrets.get("client_secret") or binding.api_secret
    client_id = binding.public_metadata.get("client_id")

    if allow_env_fallback:
        if environment == "live":
            token_env_keys: tuple[str, ...] = ("TRADIER_LIVE_ACCESS_TOKEN", "TRADIER_ACCESS_TOKEN")
            acct_env_keys: tuple[str, ...] = ("TRADIER_LIVE_ACCOUNT_ID", "TRADIER_ACCOUNT_ID")
        elif environment == "sandbox":
            # Strictly sandbox-only env vars: NEVER fall back to live TRADIER_ACCESS_TOKEN!
            token_env_keys = ("TRADIER_SANDBOX_ACCESS_TOKEN",)
            acct_env_keys = ("TRADIER_SANDBOX_ACCOUNT_ID",)
        else:
            token_env_keys = ()
            acct_env_keys = ()

        if token is None:
            for env_name in token_env_keys:
                env_val = os.environ.get(env_name, "").strip()
                if env_val:
                    token = normalize_bearer_token(env_val)
                    break
        if account_id is None:
            for env_name in acct_env_keys:
                env_val = os.environ.get(env_name, "").strip()
                if env_val:
                    if _CONTROL_OR_SPACE_RE.search(env_val) or "/" in env_val:
                        raise ContractError(f"[TRADIER] Invalid account_id in {env_name}")
                    account_id = env_val
                    break

    extra_secrets: dict[str, Any] = {}
    if token is not None:
        extra_secrets["access_token"] = token
    if refresh_token:
        extra_secrets["refresh_token"] = str(refresh_token).strip()
    if client_secret:
        extra_secrets["client_secret"] = str(client_secret).strip()

    public_meta: dict[str, Any] = {}
    if account_id is not None:
        public_meta["account_id"] = account_id
    if client_id:
        public_meta["client_id"] = str(client_id).strip()

    return CredentialBinding(
        venue="TRADIER",
        api_key=token,
        api_secret=str(client_secret).strip() if client_secret else None,
        extra_secrets=extra_secrets,
        public_metadata=public_meta,
    )


class TradierBearerSigner(RequestSignerPort):
    """`RequestSignerPort` injecting Tradier OAuth 2.0 Bearer header and JSON `Accept` header."""

    def sign(
        self,
        *,
        method: str,
        path: str,
        canonical_query: str,
        body_bytes: bytes,
        binding: CredentialBinding,
        timestamp_str: str | None = None,
    ) -> SignedRequestParts:
        del method, path, canonical_query, body_bytes, timestamp_str
        token = resolve_access_token_from_binding(binding)
        if token is None:
            raise WriteAdmissionDeniedError(
                "[TRADIER] Missing access_token in CredentialBinding for authenticated request"
            )
        return SignedRequestParts(
            headers={
                "Authorization": f"Bearer {token}",
                "Accept": "application/json",
            },
            query_suffix="",
        )
