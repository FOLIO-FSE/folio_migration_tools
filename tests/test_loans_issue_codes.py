"""The loans and circulation issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

DUE = "Provided due_date is not UTC in row=3, setting tz-info to tenant timezone (UTC)"
OUT = "Provided out_date is not UTC in row=3, setting tz-info to tenant timezone (UTC)"

# code, params, label, expected message (the text the old free-text call produced, in English)
# Raised as exceptions; covered in test_transaction_issue_codes.py
RAISED_ELSEWHERE = {
    "LOAN-DUE-BEFORE-OUT",
    "LOAN-CHECKOUT-FAILED",
    "LOAN-CHECKOUT-FAILED-SECOND-TRY",
}

GOLDEN = [
    ("CIRC-ITEM-NOT-FOUND", {}, "RECORD FAILED", "No item found for barcode"),
    ("CIRC-PATRON-NOT-FOUND", {}, "RECORD FAILED", "No patron found for barcode"),
    ("CIRC-PATRON-MULTIPLE", {}, "RECORD FAILED", "Multiple patrons found for barcode"),
    ("CIRC-PATRON-NO-GROUP", {}, "RECORD FAILED", "Fetched patron has no group assigned"),
    ("CIRC-PATRON-NO-BARCODE", {}, "RECORD FAILED", "Fetched patron has no barcode assigned"),
    (
        "CIRC-PATRON-NO-IDENTIFIER",
        {},
        "RECORD FAILED",
        "Fetched patron has no lookupable identifier value",
    ),
    ("LOAN-DUE-DATE-NOT-UTC", {"row": 3, "timezone": "UTC"}, "DATA ISSUE", DUE),
    ("LOAN-OUT-DATE-NOT-UTC", {"row": 3, "timezone": "UTC"}, "DATA ISSUE", OUT),
    (
        "LOAN-DUE-TIME-MISSING",
        {"row": 3},
        "DATA ISSUE",
        "Hour and minute not specified for due date in row=3. "
        "Assuming end of local calendar day (23:59)...",
    ),
    (
        "LOAN-RENEWAL-COUNT-UNRESOLVABLE",
        {},
        "DATA ISSUE",
        "Unresolvable renewal_count was replaced with 0.",
    ),
    ("LOAN-RENEWAL-COUNT-MISSING", {}, "DATA ISSUE", "Missing renewal count was replaced with 0."),
    (
        "LOAN-DUE-BEFORE-OUT-KEPT",
        {},
        "DATA ISSUE",
        "Due date is before out date. Legacy dates will be kept",
    ),
    (
        "LOAN-USER-NOT-DEACTIVATED",
        {"user_id": "u1", "expiration": "none"},
        "DATA ISSUE",
        "User u1 was activated for checkout and could not be deactivated. "
        "Original expirationDate: none",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,label,message", GOLDEN)
def test_loans_code_logs_the_legacy_line(english, caplog, code, params, label, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_loans_code_has_a_golden_line():
    loans = {c for c in issue_codes.REGISTRY if c.startswith(("LOAN-", "CIRC-"))} - RAISED_ELSEWHERE
    assert loans == {g[0] for g in GOLDEN}
