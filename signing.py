from __future__ import annotations

import hashlib
import hmac
import time


def sign(body: str, key: str) -> str:
    """Firma HMAC-SHA256 en hex minúsculas del body usando key como secreto."""
    return hmac.new(
        key.encode("utf-8"),
        body.encode("utf-8"),
        hashlib.sha256,
    ).hexdigest()


def build_get_payload(path: str, timestamp: int | str) -> str:
    """Construye el mensaje canónico para firmar peticiones GET del contrato v1."""
    return f"GET\n{path}\n{timestamp}"


def sign_get(path: str, timestamp: int | str, key: str) -> str:
    """Firma HMAC-SHA256 para peticiones GET usando ruta y X-Timestamp."""
    return sign(build_get_payload(path, timestamp), key)


def verify_post(body: str, signature: str, key: str) -> bool:
    """Verifica en tiempo constante la firma HMAC-SHA256 de un cuerpo POST."""
    if not signature or not key:
        return False
    expected = sign(body, key)
    return hmac.compare_digest(expected, signature.strip().lower())


def verify_get(
    path: str,
    timestamp: str,
    signature: str,
    key: str,
    now: float | None = None,
    tolerance_seconds: int = 300,
) -> tuple[bool, str]:
    """Verifica timestamp (±tolerance_seconds) y firma HMAC-SHA256 de un GET."""
    if not timestamp or not signature or not key:
        return False, "Missing X-Timestamp, X-Signature or farm key"

    try:
        ts_val = int(timestamp)
    except (TypeError, ValueError):
        return False, "Invalid X-Timestamp"

    current = time.time() if now is None else float(now)
    if abs(current - ts_val) > tolerance_seconds:
        return False, "Expired X-Timestamp"

    expected = sign_get(path, ts_val, key)
    if not hmac.compare_digest(expected, signature.strip().lower()):
        return False, "Invalid X-Signature"

    return True, "ok"
