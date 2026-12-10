"""Official Tradier Brokerage API v1 error classification, translation, and token redaction.

Handles all three official Tradier error payload shapes:
1. Brokerage validation / OMS errors (`{"errors": {"error": str | list[str]}}`), e.g.:
   `{"errors": {"error": ["Backoffice rejected override of the order.", "InitialMargin"]}}`
   or `{"errors": {"error": "Invalid parameter: symbol"}}`.
2. Apigee gateway faults (`{"fault": {"faultstring": "...", "detail": {"errorcode": "..."}}}`):
   - `oauth.v2.InvalidAccessToken` / `Invalid Access Token`
   - `keymanagement.service.InvalidAPICallAsNoApiProductMatchFound` (cross-environment sandbox vs
     production token/host mismatch!)
   - `policies.ratelimit.QuotaViolation`
3. Order rejections (`{"order": {"status": "rejected"|"error", "reason_description": "..."}}`).
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from dataclasses import dataclass
from typing import Any

from bt_api_base.adapter.security import CredentialBinding, redact_sensitive_text
from bt_api_base.error import ErrorTranslator, UnifiedError, UnifiedErrorCode
from bt_api_base.exceptions import RequestFailedError

_BEARER_HEADER_RE = re.compile(r"(?i)\b(Bearer|Basic)\s+[A-Za-z0-9._~+/=-]+")
_REDACTED_KEY_NAMES: tuple[str, ...] = (
    "access_token",
    "refresh_token",
    "client_secret",
    "oauth_client_secret",
    "bearer_token",
    "api_key",
    "api_secret",
    "password",
    "code",
)
_REDACTED_KEYS_EXPR = "|".join(_REDACTED_KEY_NAMES)
_SECRET_QUERY_KV_RE = re.compile(rf"(?i)\b({_REDACTED_KEYS_EXPR})=([^&\s\"'<>]+)")
_SECRET_JSON_KV_RE = re.compile(
    rf'(?i)("(?:{_REDACTED_KEYS_EXPR})"\s*:\s*")([^"]+)(")'
)

__all__ = [
    "ClassifiedTradierError",
    "TradierErrorTranslator",
    "classify_tradier_error",
    "extract_tradier_error_from_exception",
    "is_tradier_payload_error",
    "redact_tradier_sensitive_data",
]


@dataclass(frozen=True, slots=True)
class ClassifiedTradierError:
    """Structured error decision preserving definite-reject vs execution-unknown semantics."""

    code: str
    message: str
    unified_code: UnifiedErrorCode
    definite_reject: bool
    execution_unknown: bool
    is_auth_error: bool = False
    is_rate_limit: bool = False


def redact_tradier_sensitive_data(
    text: str,
    binding: CredentialBinding | None = None,
) -> str:
    """Scrub Bearer/Basic tokens, query/form/JSON secret keys, and bound secrets from messages."""
    scrubbed = _BEARER_HEADER_RE.sub(r"\1 ***REDACTED***", str(text or ""))
    scrubbed = _SECRET_QUERY_KV_RE.sub(r"\1=***REDACTED***", scrubbed)
    scrubbed = _SECRET_JSON_KV_RE.sub(r"\1***REDACTED***\3", scrubbed)
    return redact_sensitive_text(scrubbed, binding)


def _extract_raw_error_parts(payload: Mapping[str, Any]) -> tuple[str, str] | None:
    # 1. Apigee `fault` envelope
    fault = payload.get("fault")
    if isinstance(fault, Mapping):
        fault_str = str(fault.get("faultstring") or "Tradier gateway fault").strip()
        detail = fault.get("detail")
        err_code = (
            str(detail.get("errorcode")).strip()
            if isinstance(detail, Mapping) and detail.get("errorcode")
            else "APIGEE_FAULT"
        )
        return err_code, fault_str

    # 2. Brokerage `errors.error` envelope (`str` or `list[str]`)
    errors_obj = payload.get("errors")
    if isinstance(errors_obj, Mapping) and "error" in errors_obj:
        raw_err = errors_obj.get("error")
        if isinstance(raw_err, list):
            parts = [
                str(item).strip() for item in raw_err if item is not None and str(item).strip()
            ]
        elif raw_err is not None and str(raw_err).strip():
            parts = [str(raw_err).strip()]
        else:
            parts = ["Tradier API error"]
        joined = "; ".join(parts)
        code_hint = next(
            (p for p in reversed(parts) if re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{2,64}", p)),
            "TRADIER_API_ERROR",
        )
        return code_hint, joined
    if isinstance(errors_obj, list) and errors_obj:
        parts = [str(item).strip() for item in errors_obj if item is not None and str(item).strip()]
        if parts:
            return "TRADIER_API_ERROR", "; ".join(parts)

    # 3. Direct `error` / `message` string
    if isinstance(payload.get("error"), str) and str(payload["error"]).strip():
        err_val = str(payload["error"]).strip()
        desc_val = str(payload.get("error_description") or err_val).strip()
        return err_val, desc_val

    # 4. Order rejection inside `order` object
    order_obj = payload.get("order")
    if isinstance(order_obj, Mapping):
        st = str(order_obj.get("status") or "").strip().lower()
        if st in {"rejected", "error"}:
            reason = str(
                order_obj.get("reason_description") or order_obj.get("message") or f"Order {st}"
            ).strip()
            return f"ORDER_{st.upper()}", reason

    return None


def is_tradier_payload_error(payload: Any) -> bool:
    """Return True if a parsed JSON payload represents a Tradier or Apigee error."""
    if not isinstance(payload, Mapping):
        return False
    return _extract_raw_error_parts(payload) is not None


def classify_tradier_error(
    payload: Any,
    *,
    status_code: int | None = None,
    binding: CredentialBinding | None = None,
) -> ClassifiedTradierError | None:
    """Classify a Tradier error payload/status into definite-reject vs execution-unknown."""
    extracted = _extract_raw_error_parts(payload) if isinstance(payload, Mapping) else None
    if extracted is None and (status_code is None or status_code < 400):
        return None

    raw_code, raw_msg = extracted if extracted is not None else (f"HTTP_{status_code}", "")
    safe_msg = redact_tradier_sensitive_data(raw_msg or raw_code, binding)
    lower = f"{raw_code} {raw_msg}".lower()

    # Rate limit (HTTP 429 or QuotaViolation)
    if status_code == 429 or "quotaviolation" in lower or "rate limit" in lower:
        return ClassifiedTradierError(
            code="RATE_LIMIT_EXCEEDED",
            message=safe_msg,
            unified_code=UnifiedErrorCode.RATE_LIMIT_EXCEEDED,
            definite_reject=True,
            execution_unknown=False,
            is_rate_limit=True,
        )

    # Sandbox vs Production token/product mismatch or invalid/expired Bearer token
    if "no apiproduct match found" in lower or "invalidapicallasnoapiproductmatchfound" in lower:
        return ClassifiedTradierError(
            code="ENVIRONMENT_TOKEN_MISMATCH",
            message=safe_msg,
            unified_code=UnifiedErrorCode.PERMISSION_DENIED,
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=True,
        )
    if (
        status_code == 401
        or "invalidaccesstoken" in lower
        or "invalid access token" in lower
        or "access token expired" in lower
        or "expired" in lower
        and "token" in lower
    ):
        is_expired = "expired" in lower
        return ClassifiedTradierError(
            code="TOKEN_EXPIRED" if is_expired else "INVALID_ACCESS_TOKEN",
            message=safe_msg,
            unified_code=(
                UnifiedErrorCode.SESSION_EXPIRED if is_expired else UnifiedErrorCode.INVALID_API_KEY
            ),
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=True,
        )
    if status_code == 403 or "unauthorized" in lower or "forbidden" in lower:
        return ClassifiedTradierError(
            code="PERMISSION_DENIED",
            message=safe_msg,
            unified_code=UnifiedErrorCode.PERMISSION_DENIED,
            definite_reject=True,
            execution_unknown=False,
            is_auth_error=True,
        )

    # Server / gateway timeout / backoffice communication ambiguity -> EXECUTION_UNKNOWN!
    if (
        (status_code is not None and (status_code >= 500 or status_code == 408))
        or "timeout" in lower
        or "timed out" in lower
        or "temporarily unavailable" in lower
        or "service unavailable" in lower
        or "internal server error" in lower
        or "gateway" in lower
        and "fault" in lower
        and status_code not in {400, 401, 403, 404}
    ):
        return ClassifiedTradierError(
            code=raw_code if raw_code != "TRADIER_API_ERROR" else f"HTTP_{status_code or 500}",
            message=safe_msg,
            unified_code=UnifiedErrorCode.INTERNAL_ERROR,
            definite_reject=False,
            execution_unknown=True,
        )

    # Insufficient buying power / margin
    if (
        "initialmargin" in lower
        or "buying power" in lower
        or "insufficient" in lower
        or "margin" in lower
        and ("reject" in lower or "exceed" in lower or "not enough" in lower)
    ):
        return ClassifiedTradierError(
            code="INSUFFICIENT_BUYING_POWER",
            message=safe_msg,
            unified_code=UnifiedErrorCode.INSUFFICIENT_BALANCE,
            definite_reject=True,
            execution_unknown=False,
        )

    # Order not found / already terminal
    if (
        status_code == 404
        or "order not found" in lower
        or "not found" in lower
        or "already canceled" in lower
        or "already cancelled" in lower
        or "already filled" in lower
    ):
        return ClassifiedTradierError(
            code="ORDER_NOT_FOUND",
            message=safe_msg,
            unified_code=UnifiedErrorCode.ORDER_NOT_FOUND,
            definite_reject=True,
            execution_unknown=False,
        )

    # Invalid symbol
    if "invalid symbol" in lower or "unknown symbol" in lower or "invalid option symbol" in lower:
        return ClassifiedTradierError(
            code="INVALID_SYMBOL",
            message=safe_msg,
            unified_code=UnifiedErrorCode.INVALID_SYMBOL,
            definite_reject=True,
            execution_unknown=False,
        )

    # Market closed / unsupported order parameter / backoffice definite reject
    if "market is closed" in lower or "outside market hours" in lower:
        return ClassifiedTradierError(
            code="MARKET_CLOSED",
            message=safe_msg,
            unified_code=UnifiedErrorCode.MARKET_CLOSED,
            definite_reject=True,
            execution_unknown=False,
        )
    if (
        "invalid parameter" in lower
        or "missing required" in lower
        or "invalid duration" in lower
        or "invalid type" in lower
        or "invalid side" in lower
        or "quantity" in lower
        or "price" in lower
        or "rejected" in lower
        or status_code in {400, 422}
    ):
        return ClassifiedTradierError(
            code=raw_code if raw_code != "TRADIER_API_ERROR" else "INVALID_PARAMETER",
            message=safe_msg,
            unified_code=UnifiedErrorCode.INVALID_PARAMETER,
            definite_reject=True,
            execution_unknown=False,
        )

    # Unknown non-4xx body without explicit rejection -> fail safe to EXECUTION_UNKNOWN on writes
    if status_code is None:
        return ClassifiedTradierError(
            code=raw_code,
            message=safe_msg,
            unified_code=UnifiedErrorCode.API_ERROR,
            definite_reject=True,
            execution_unknown=False,
        )
    return ClassifiedTradierError(
        code=raw_code,
        message=safe_msg,
        unified_code=UnifiedErrorCode.INTERNAL_ERROR,
        definite_reject=False,
        execution_unknown=True,
    )


def extract_tradier_error_from_exception(
    exc: BaseException,
    *,
    binding: CredentialBinding | None = None,
) -> ClassifiedTradierError | None:
    """Parse structured Tradier JSON or plain-text error bodies attached to `RequestFailedError`."""
    status_code = getattr(exc, "status_code", None)
    raw_text = str(getattr(exc, "message", None) or str(exc)).strip()
    if status_code is None and "Write failed before transmission" in raw_text:
        return ClassifiedTradierError(
            code="WRITE_NOT_SENT",
            message=redact_tradier_sensitive_data(raw_text, binding),
            unified_code=UnifiedErrorCode.CONNECTION_REFUSED,
            definite_reject=True,
            execution_unknown=False,
        )

    parsed: Any = None
    brace_idx = raw_text.find("{")
    if brace_idx >= 0:
        try:
            parsed = json.loads(raw_text[brace_idx:])
        except Exception:
            parsed = None

    if isinstance(parsed, Mapping):
        classified = classify_tradier_error(parsed, status_code=status_code, binding=binding)
        if classified is not None:
            return classified

    if status_code is not None:
        if int(status_code) >= 500 or int(status_code) == 408:
            return ClassifiedTradierError(
                code=f"HTTP_{status_code}",
                message=redact_tradier_sensitive_data(raw_text, binding),
                unified_code=UnifiedErrorCode.INTERNAL_ERROR,
                definite_reject=False,
                execution_unknown=True,
            )
        return classify_tradier_error(
            {"error": raw_text or f"HTTP {status_code}"},
            status_code=int(status_code),
            binding=binding,
        )

    if isinstance(exc, RequestFailedError):
        return ClassifiedTradierError(
            code="REQUEST_FAILED",
            message=redact_tradier_sensitive_data(raw_text, binding),
            unified_code=UnifiedErrorCode.NETWORK_TIMEOUT,
            definite_reject=False,
            execution_unknown=True,
        )
    return None


class TradierErrorTranslator(ErrorTranslator):
    """L0 `ErrorTranslator` bound to `VenuePluginManifest.error_translator_ref`."""

    @classmethod
    def translate(cls, raw_error: dict[str, Any], venue: str = "TRADIER") -> UnifiedError | None:
        if not isinstance(raw_error, Mapping):
            return None
        classified = classify_tradier_error(raw_error)
        if classified is None:
            return None
        return UnifiedError(
            code=classified.unified_code,
            category=cls._get_category(classified.unified_code),
            venue=venue,
            message=classified.message,
            original_error=f"{classified.code}: {classified.message}",
            context={
                "error_code": classified.code,
                "definite_reject": classified.definite_reject,
                "execution_unknown": classified.execution_unknown,
            },
        )
