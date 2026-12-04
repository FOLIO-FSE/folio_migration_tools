"""Transaction and fee/fine raise sites log coded lines."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.helper import Helper  # noqa: F401

RAISED = [
    (
        "LOAN-DUE-BEFORE-OUT",
        {},
        "Due date is before out date, or date information is missing from both",
    ),
    ("REQ-REQUIRED-PROPS-MISSING", {"missing": "a, b"}, "Required properties missing: a, b"),
    ("FEE-STORE-FAILED", {}, "Failed when storing"),
    (
        "FEE-SUM-INVALID",
        {"property_name": "p"},
        "p Value must only contain numbers/decimals.",
    ),
    ("FEE-USER-NOT-IN-FOLIO", {}, "No matching user in FOLIO for barcode"),
    ("LOAN-CHECKOUT-FAILED", {}, "Loans failing during checkout"),
    ("LOAN-CHECKOUT-FAILED-SECOND-TRY", {}, "Loans failing during checkout, second try"),
    (
        "POST-HTTP-422",
        {"status": 422, "size": 10, "timestamp": "T"},
        "HTTP 422\tRequest size: 10T\n",
    ),
    (
        "POST-HTTP-ERROR",
        {"status": 500, "size": 10, "timestamp": "T"},
        "HTTP 500\tRequest size: 10T\n",
    ),
    ("COURSE-STORE-FAILED", {}, "Failed when storing"),
    ("COURSE-LINK-IDS-FAILED", {}, "Failed when creating and linking ids"),
    (
        "ITEM-HOLDINGS-NOT-FOUND",
        {},
        "Holdings id referenced in legacy item was not found amongst transformed Holdings records",
    ),
    ("USER-LAST-NAME-MISSING", {}, "Last name is missing"),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", RAISED)
def test_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    TransformationRecordFailedError("id1", data_value="v", code=code, **params).log_it()
    assert caplog.records[-1].getMessage() == f"RECORD FAILED\tid1\t{message}\tv"


def test_every_code_has_a_golden_line():
    prefixes = ("LOAN-DUE-BEFORE-OUT", "LOAN-CHECKOUT-", "REQ-REQUIRED-", "FEE-", "POST-", "COURSE-", "ITEM-HOLDINGS", "USER-LAST")
    found = {c for c in issue_codes.REGISTRY if c.startswith(prefixes)}
    assert {r[0] for r in RAISED} <= found
    assert {c for c in found if c.startswith(("FEE-", "REQ-REQUIRED-", "POST-", "COURSE-", "ITEM-HOLDINGS", "USER-LAST"))} <= {r[0] for r in RAISED}
