"""The users issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

# code, params, expected message (the text the old free-text call produced, in English)
# Raised as an exception; covered in test_transaction_issue_codes.py
RAISED_ELSEWHERE = {"USER-LAST-NAME-MISSING"}

GOLDEN = [
    ("USER-TRANSFORM-FAILED", {"message": "bad user"}, "bad user"),
    (
        "USER-ADDRESS-PRIMARY-MULTIPLE",
        {},
        "Too many addresses mapped as primary. Setting first one to primary.",
    ),
    (
        "USER-ADDRESS-TYPE-MISSING",
        {},
        "personal.addresses.addressTypeId is required. Discarding address.",
    ),
    (
        "USER-ADDRESS-TYPE-DUPLICATE",
        {},
        "Duplicate personal.addresses.addressTypeId detected. Discarding duplicate address.",
    ),
    *[
        (code, {"field": field, "other": "u1"}, f"Duplicate {field} value, also used by record u1")
        for code, field in [
            ("USER-BARCODE-DUPLICATE", "barcode"),
            ("USER-EXTERNAL-SYSTEM-ID-DUPLICATE", "externalSystemId"),
            ("USER-USERNAME-DUPLICATE", "username"),
            ("USER-CUSTOM-FIELD-DUPLICATE", "studentId"),
        ]
    ],
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_users_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    label = "RECORD FAILED" if issue_codes.REGISTRY[code].severity == "record_failed" else "DATA ISSUE"
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_users_code_has_a_golden_line():
    users = {c for c in issue_codes.REGISTRY if c.startswith("USER-")} - RAISED_ELSEWHERE
    assert users == {g[0] for g in GOLDEN}
