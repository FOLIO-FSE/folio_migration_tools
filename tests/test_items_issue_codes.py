"""The items issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

# code, label, expected message (the text the old free-text call produced, in English)
# Raised as an exception; covered in test_transaction_issue_codes.py
RAISED_ELSEWHERE = {"ITEM-HOLDINGS-NOT-FOUND"}

GOLDEN = [
    ("ITEM-BARCODE-DUPLICATE", "DATA ISSUE", "Duplicate barcode"),
    (
        "ITEM-BOUNDWITH-HOLDINGS-NOT-FOUND",
        # Only the bound-with link is dropped; the item is still written
        "DATA ISSUE",
        "Holdings for boundwith relationship not found in holdings id map",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,label,message", GOLDEN)
def test_items_code_logs_the_legacy_line(english, caplog, code, label, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v")
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_items_code_has_a_golden_line():
    items = {c for c in issue_codes.REGISTRY if c.startswith("ITEM-")} - RAISED_ELSEWHERE
    assert items == {g[0] for g in GOLDEN}
