"""The requests issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

# code, params, expected message (the text the old free-text call produced, in English)
# Raised as exceptions; covered in test_transaction_issue_codes.py
RAISED_ELSEWHERE = {"REQ-REQUIRED-PROPS-MISSING"}

GOLDEN = [
    ("REQ-PATRON-NOT-FOUND", {}, "No user with barcode."),
    ("REQ-ITEM-NOT-FOUND", {}, "No item with barcode"),
    ("REQ-NO-ITEM-BARCODE", {}, "Request without matched item barcode"),
    ("REQ-NO-PATRON-BARCODE", {}, "Request without matched patron barcode"),
    ("REQ-FAILED", {"message": "a; b"}, "a; b"),
    ("REQ-SOURCE-INVALID", {"message": "x - y"}, "x - y"),
    ("REQ-CREATE-CLIENT-ERROR", {"message": "Connection error"}, "Connection error"),
    ("REQ-CREATE-SERVER-ERROR", {"message": "HTTP 500: boom"}, "HTTP 500: boom"),
    ("REQ-CREATE-ERROR", {"message": "oops"}, "oops"),
    (
        "REQ-USER-NOT-DEACTIVATED",
        {"user_id": "u1", "expiration": "none"},
        "User u1 was activated for a request and could not be deactivated. "
        "Original expirationDate: none",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_requests_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    # Every request code but REQ-USER-NOT-DEACTIVATED means the request was not created
    label = issue_codes.log_label(issue_codes.get_code(code).severity)
    assert label == ("DATA ISSUE" if code == "REQ-USER-NOT-DEACTIVATED" else "RECORD FAILED")
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_requests_code_has_a_golden_line():
    requests = {c for c in issue_codes.REGISTRY if c.startswith("REQ-")} - RAISED_ELSEWHERE
    assert requests == {g[0] for g in GOLDEN}
