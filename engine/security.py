"""Authentication, vendor HMAC verification, and signed approval callback helpers."""

from __future__ import annotations

import base64
import hashlib
import hmac
import time

from fastapi import Depends, HTTPException, Request, status

from engine.config import EngineSettings, get_settings


def verify_hmac_sha256_hex(secret: str, raw_body: bytes, provided_sig: str | None) -> bool:
    """Verify `sha256=<hex>` or raw `<hex>` HMAC-SHA256 signature in constant time."""
    if not secret or not provided_sig:
        return False
    expected_hex = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    cleaned = provided_sig.strip()
    if cleaned.lower().startswith("sha256="):
        cleaned = cleaned.split("=", 1)[1].strip()
    return hmac.compare_digest(expected_hex, cleaned.lower())


def sign_payload_sha256(secret: str, raw_body: bytes) -> str:
    """Produce canonical `sha256=<hex>` signature header value."""
    digest = hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).hexdigest()
    return f"sha256={digest}"


def build_approval_action_token(secret: str, approval_id: str, expires_unix: int) -> str:
    """Build signed action token `<expires_unix>.<hex>` scoped to `approval_id:expires_unix`."""
    msg = f"{approval_id}:{expires_unix}".encode("utf-8")
    sig = hmac.new(secret.encode("utf-8"), msg, hashlib.sha256).hexdigest()
    return f"{expires_unix}.{sig}"


def verify_approval_action_token(secret: str, approval_id: str, token: str | None) -> bool:
    """Verify a signed approval callback token and check expiry."""
    if not secret or not token or "." not in token:
        return False
    raw_exp, provided_sig = token.split(".", 1)
    try:
        expires_unix = int(raw_exp)
    except ValueError:
        return False
    if time.time() > expires_unix:
        return False
    expected_msg = f"{approval_id}:{expires_unix}".encode("utf-8")
    expected_sig = hmac.new(secret.encode("utf-8"), expected_msg, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected_sig, provided_sig.strip().lower())


def verify_slack_signature(
    signing_secret: str,
    timestamp_header: str | None,
    signature_header: str | None,
    raw_body: bytes,
) -> bool:
    """Verify Slack `X-Slack-Signature` (`v0=...`) within a 5-minute replay window."""
    if not signing_secret or not timestamp_header or not signature_header:
        return False
    try:
        ts = int(timestamp_header)
    except ValueError:
        return False
    if abs(time.time() - ts) > 300:
        return False
    basestring = f"v0:{ts}:".encode("utf-8") + raw_body
    expected = "v0=" + hmac.new(signing_secret.encode("utf-8"), basestring, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, signature_header.strip())


async def require_api_write_key(
    request: Request,
    settings: EngineSettings = Depends(get_settings),
) -> None:
    """Validate `X-API-Key` header for mutating UI/operator endpoints."""
    provided = request.headers.get("X-API-Key", "")
    if not provided or not hmac.compare_digest(provided, settings.api_write_key):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid X-API-Key header.",
        )


async def require_not_readonly_demo(
    settings: EngineSettings = Depends(get_settings),
) -> None:
    """Block destructive mutations when `READONLY_DEMO_MODE=true`."""
    if settings.readonly_demo_mode:
        raise HTTPException(
            status_code=status.HTTP_403_FORBIDDEN,
            detail="Operation disabled in READONLY_DEMO_MODE.",
        )


async def require_internal_token(
    request: Request,
    settings: EngineSettings = Depends(get_settings),
) -> None:
    """Validate `X-Internal-Token` header for internal service endpoints."""
    provided = request.headers.get("X-Internal-Token", "")
    if not provided or not hmac.compare_digest(provided, settings.internal_service_token):
        raise HTTPException(
            status_code=status.HTTP_401_UNAUTHORIZED,
            detail="Missing or invalid X-Internal-Token header.",
        )


def verify_vendor_pos_request(
    *,
    source: str,
    raw_body: bytes,
    request: Request,
    settings: EngineSettings,
) -> None:
    """Authenticate `POST /api/v1/ingest/orders` via vendor HMAC or `X-API-Key`."""
    vendor = source.strip().lower()
    api_key = request.headers.get("X-API-Key", "")
    has_valid_api_key = bool(api_key and hmac.compare_digest(api_key, settings.api_write_key))

    if vendor == "native":
        if not has_valid_api_key:
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Native POS ingestion requires a valid X-API-Key.",
            )
        return

    if vendor == "shopify":
        secret = settings.shopify_webhook_secret
        sig = request.headers.get("X-Shopify-Hmac-Sha256", "")
        if secret:
            digest = base64.b64encode(
                hmac.new(secret.encode("utf-8"), raw_body, hashlib.sha256).digest()
            ).decode("utf-8")
            if sig and hmac.compare_digest(digest, sig.strip()):
                return
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid X-Shopify-Hmac-Sha256 signature.",
            )
    elif vendor == "petpooja":
        secret = settings.petpooja_webhook_secret
        sig = request.headers.get("X-Petpooja-Signature", "")
        if secret:
            if verify_hmac_sha256_hex(secret, raw_body, sig):
                return
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid X-Petpooja-Signature header.",
            )
    elif vendor == "urbanpiper":
        secret = settings.urbanpiper_webhook_secret
        sig = request.headers.get("X-UrbanPiper-Signature", "")
        if secret:
            if verify_hmac_sha256_hex(secret, raw_body, sig):
                return
            raise HTTPException(
                status_code=status.HTTP_401_UNAUTHORIZED,
                detail="Invalid X-UrbanPiper-Signature header.",
            )
    else:
        raise HTTPException(
            status_code=status.HTTP_400_BAD_REQUEST,
            detail=f"Unsupported POS source '{source}'.",
        )

    # Doc 4 Section 4.6: allow X-API-Key fallback only in development/test when vendor secret is unset
    if settings.app_env != "production" and has_valid_api_key:
        return

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail=f"Missing vendor webhook signature or configured secret for '{vendor}'.",
    )


def verify_approval_callback_auth(
    *,
    request: Request,
    raw_body: bytes,
    approval_id: str,
    settings: EngineSettings,
) -> None:
    """Authenticate approval decision via `X-API-Key`, Slack signature, or signed action token."""
    api_key = request.headers.get("X-API-Key", "")
    if api_key and hmac.compare_digest(api_key, settings.api_write_key):
        return

    slack_sig = request.headers.get("X-Slack-Signature")
    slack_ts = request.headers.get("X-Slack-Request-Timestamp")
    if slack_sig and verify_slack_signature(
        settings.slack_signing_secret, slack_ts, slack_sig, raw_body
    ):
        return

    action_token = request.headers.get("X-GeoSurge-Action-Token") or request.query_params.get(
        "token"
    )
    if action_token and verify_approval_action_token(
        settings.webhook_secret, approval_id, action_token
    ):
        return

    raise HTTPException(
        status_code=status.HTTP_401_UNAUTHORIZED,
        detail="Approval decision requires X-API-Key, X-Slack-Signature, or valid action token.",
    )
