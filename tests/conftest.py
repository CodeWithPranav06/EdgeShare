import pytest

import config


@pytest.fixture(autouse=True)
def no_browser(monkeypatch):
    """Tests must never open a real browser window."""
    monkeypatch.setattr(config, "OPEN_DASHBOARD_ON_FAILOVER", False)
