"""Shared test setup."""
import pytest


@pytest.fixture(autouse=True)
def _isolated_ifetch_config(tmp_path, monkeypatch):
    """Keep a developer's own ``ifetch setup`` out of the tests.

    Without this, a remembered email in ~/.config/ifetch would be applied as
    ICLOUD_EMAIL and change the outcome of any test that expects none.
    """
    monkeypatch.setenv("IFETCH_CONFIG", str(tmp_path / "ifetch-config.json"))
