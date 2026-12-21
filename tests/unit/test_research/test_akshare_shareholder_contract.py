"""Catch real AkShare argument drift without making a network request."""
from types import SimpleNamespace
from unittest.mock import create_autospec

from research.providers.akshare_shareholders import AkshareShareholdersProvider


def test_production_top_holders_call_binds_installed_akshare_signature():
    import akshare

    payload = object()
    upstream = create_autospec(akshare.stock_main_stock_holder, return_value=payload)
    adapter = AkshareShareholdersProvider()

    assert adapter._fetch_top_holders_payload(
        SimpleNamespace(stock_main_stock_holder=upstream), "688845"
    ) is payload
    upstream.assert_called_once_with(symbol="688845")
