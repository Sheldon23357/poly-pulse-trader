from __future__ import annotations

from dataclasses import dataclass
from typing import Any


@dataclass(frozen=True)
class ClobApiCredentials:
    api_key: str
    secret: str
    passphrase: str
    raw: Any

    @property
    def redacted_api_key(self) -> str:
        if len(self.api_key) <= 8:
            return "***"
        return f"{self.api_key[:4]}...{self.api_key[-4:]}"


def _get_value(raw: Any, *names: str) -> str:
    for name in names:
        if isinstance(raw, dict) and raw.get(name):
            return str(raw[name])
        if hasattr(raw, name):
            value = getattr(raw, name)
            if value:
                return str(value)
    return ""


def normalize_clob_credentials(raw: Any) -> ClobApiCredentials:
    credentials = ClobApiCredentials(
        api_key=_get_value(raw, "api_key", "apiKey", "key"),
        secret=_get_value(raw, "secret", "api_secret"),
        passphrase=_get_value(raw, "passphrase", "api_passphrase"),
        raw=raw,
    )
    if not credentials.api_key or not credentials.secret or not credentials.passphrase:
        raise RuntimeError("Polymarket returned incomplete API credentials")
    return credentials


def _new_client_class() -> type | None:
    try:
        from py_clob_client_v2 import ClobClient
    except ImportError:
        return None
    return ClobClient


def _legacy_client_class() -> type | None:
    try:
        from py_clob_client.client import ClobClient
    except ImportError:
        return None
    return ClobClient


def derive_api_credentials(host: str, chain_id: int, private_key: str) -> ClobApiCredentials:
    """Create or derive Polymarket CLOB API credentials without placing orders."""
    ClobClient = _new_client_class()
    if ClobClient is not None:
        try:
            client = ClobClient(host=host, chain_id=chain_id, key=private_key)
        except TypeError:
            client = ClobClient(host, chain_id=chain_id, key=private_key)
        try:
            raw = client.create_or_derive_api_key()
        except Exception:
            raw = client.derive_api_key()
        return normalize_clob_credentials(raw)

    LegacyClobClient = _legacy_client_class()
    if LegacyClobClient is None:
        raise RuntimeError("Missing CLOB SDK. Install live dependencies with: pip install -e \".[live]\"")

    client = LegacyClobClient(host, key=private_key, chain_id=chain_id)
    raw = client.create_or_derive_api_creds()
    return normalize_clob_credentials(raw)


def build_authenticated_clob_client(
    host: str,
    chain_id: int,
    private_key: str,
    signature_type: int,
    funder_address: str,
) -> Any:
    """Build an authenticated CLOB client for live order operations."""
    ClobClient = _new_client_class()
    if ClobClient is not None:
        # Proxy/safe wallets sign and derive credentials in the same identity
        # context used for orders. Omitting these fields produces an API key for
        # the EOA and fails with a 400 for signature type 2 accounts.
        client_kwargs: dict[str, Any] = {
            "host": host,
            "chain_id": chain_id,
            "key": private_key,
            "signature_type": signature_type,
        }
        if funder_address:
            client_kwargs["funder"] = funder_address
        try:
            credentials_client = ClobClient(**client_kwargs)
        except TypeError:
            # Keep compatibility with older SDKs that only support EOA setup.
            credentials_client = ClobClient(host=host, chain_id=chain_id, key=private_key)
        try:
            raw_creds = credentials_client.create_or_derive_api_key()
        except Exception:
            raw_creds = credentials_client.derive_api_key()
        return ClobClient(**(client_kwargs | {"creds": raw_creds}))

    LegacyClobClient = _legacy_client_class()
    if LegacyClobClient is None:
        raise RuntimeError("Missing CLOB SDK. Install live dependencies with: pip install -e \".[live]\"")

    client = LegacyClobClient(
        host,
        key=private_key,
        chain_id=chain_id,
        signature_type=signature_type,
        funder=funder_address,
    )
    client.set_api_creds(client.create_or_derive_api_creds())
    return client
