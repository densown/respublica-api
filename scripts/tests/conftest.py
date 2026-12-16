"""Macht das scripts/-Verzeichnis importierbar (bis M-016 ein echtes Package liefert)."""

import sys
from pathlib import Path

SCRIPTS_DIR = Path(__file__).resolve().parent.parent
if str(SCRIPTS_DIR) not in sys.path:
    sys.path.insert(0, str(SCRIPTS_DIR))


import pytest


@pytest.fixture(autouse=True)
def _ohne_abstand(monkeypatch):
    """Kein Mindestabstand zwischen Abrufen in Tests, sonst zaehlen die Pausen mit."""
    from lib import aw

    monkeypatch.setattr(aw, "ABSTAND_SEK", 0)
