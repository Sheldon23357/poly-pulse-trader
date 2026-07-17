import pytest

from polymarket_trader.clients import auth
from polymarket_trader.clients.auth import normalize_clob_credentials


def test_normalize_credentials_accepts_api_key_spellings():
    credentials = normalize_clob_credentials(
        {"apiKey": "abcd1234wxyz", "secret": "secret", "passphrase": "passphrase"}
    )

    assert credentials.api_key == "abcd1234wxyz"
    assert credentials.redacted_api_key == "abcd...wxyz"


def test_normalize_credentials_accepts_v2_sdk_fields():
    class RawCredentials:
        api_key = "abcd1234wxyz"
        api_secret = "secret"
        api_passphrase = "passphrase"

    credentials = normalize_clob_credentials(RawCredentials())

    assert credentials.api_key == "abcd1234wxyz"
    assert credentials.secret == "secret"
    assert credentials.passphrase == "passphrase"


def test_derive_api_credentials_reports_missing_sdk(monkeypatch):
    monkeypatch.setattr(auth, "_new_client_class", lambda: None)
    monkeypatch.setattr(auth, "_legacy_client_class", lambda: None)

    with pytest.raises(RuntimeError, match="Missing CLOB SDK"):
        auth.derive_api_credentials("https://clob.polymarket.com", 137, "0xabc")
