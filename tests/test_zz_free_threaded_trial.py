"""Fails on Python 3.14t and hangs on 3.15t, to see what the CI jobs do then."""

from __future__ import annotations

import sys
import sysconfig
import time

import pytest


@pytest.mark.skipif(
    not sysconfig.get_config_var("Py_GIL_DISABLED"), reason="free-threaded builds only"
)
def test_trial() -> None:
    if sys.version_info >= (3, 15):
        time.sleep(3600)
    pytest.fail("on purpose")
