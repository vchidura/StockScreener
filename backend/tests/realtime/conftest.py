"""Shared fixtures for the realtime tests.

Two defaults of the OS lanes changed on Nov 30 2026. The older lane-assembly tests in this folder were written for
what they still test, so by default they run with the earlier defaults; a test about the new default asks for it.

1. The corrected OS stock trigger (`os_setup_quality_v1`) sits in the v2 input read and makes one read of its own (the
   session's 5-minute bars). Those tests drive the read with small fake cursors and are about what happens after the
   signals exist, so the rule passes their signals through unchanged. `@pytest.mark.real_os_setup_rule` runs it; the
   rule itself is tested in `tests/persona/test_os_setup_quality*.py`.
2. The OS confirmation with the setting unset is now STOCK_ONLY. The RATIO basis stays in the code (selectable by the
   setting) and most tests here are about it, so they run with RATIO as the unset default.
   `@pytest.mark.os_default_confirmation` keeps the real default.
"""
import pytest


def pytest_configure(config):
    config.addinivalue_line("markers", "real_os_setup_rule: run the corrected OS stock trigger in the v2 input read")
    config.addinivalue_line("markers", "os_default_confirmation: keep the real default OS confirmation (STOCK_ONLY)")


@pytest.fixture(autouse=True)
def _os_lane_defaults_of_the_older_tests(request, monkeypatch):
    from realtime import advanced_options_os_participation as participation

    if request.node.get_closest_marker("real_os_setup_rule") is None:
        from realtime import advanced_options_os_setup_quality as lane

        monkeypatch.setattr(lane, "apply_setup_rule", lambda cursor, plan, captured, signals: signals)
    if request.node.get_closest_marker("os_default_confirmation") is None:
        monkeypatch.setattr(participation, "DEFAULT_CONFIRMATION", "RATIO")
    participation.os_participation_policy.cache_clear()
    yield
    participation.os_participation_policy.cache_clear()
