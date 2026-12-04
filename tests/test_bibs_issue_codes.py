"""The bibs issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.helper import Helper

# code, params, expected message (the text the old free-text call produced, in English)
GOLDEN = [
    ("BIB-LEADER-DELETED", {}, "d in leader. Is this correct?"),
    (
        "BIB-MAIN-ENTRY-MULTIPLE",
        {},
        "Multiple main entry fields in record. Record will fail Data Import. "
        "Creating Instance anyway.",
    ),
    ("BIB-TYPE-336A-UNMATCHED", {}, "instance type name (336$a) -Unsuccessful matching"),
    ("BIB-TYPE-336B-NOT-FOUND", {}, "instance type code (336$b) not found in FOLIO"),
    ("BIB-FORMAT-CODE-NOT-FOUND", {}, "Instance format Code not found in FOLIO"),
    ("BIB-FORMAT-337A-338A-UNMATCHED", {}, "Unsuccessful matching on 337$a and 338$a"),
    (
        "BIB-FORMAT-NO-337",
        {},
        "No corresponding 337 to 338 even though 338$b was one character",
    ),
    ("BIB-FORMAT-NO-CORRESPONDING-B", {}, "No corresponding $b in corresponding 338"),
    ("BIB-LANG-OTHER-SOURCE", {}, "Field with other Language code"),
    ("BIB-LANG-UNRECOGNIZED", {}, "Unrecognized language codes in record"),
]


# Raised as TransformationRecordFailedError: code, params, expected message
RAISED = [
    ("BIB-NO-245", {}, "No 245 field in MARC record"),
    (
        "BIB-999C-MISSING",
        {},
        "999 $c is missing, although it is required for this legacy ILS choice",
    ),
    (
        "BIB-ALEPH-ID-MISSING",
        {},
        "001 is missing.although that or 998$b is required for Aleph migrations",
    ),
    (
        "BIB-CUSTOM-ID-MISSING",
        {"field": "035$a"},
        "035$a is missing from record but is required in all records",
    ),
    (
        "BIB-SIERRA-ID-MISSING",
        {},
        "907 $a is missing, although it is required for Sierra/iii migrations",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_bibs_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


@pytest.mark.parametrize("code,params,message", RAISED)
def test_bibs_exception_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    TransformationRecordFailedError("id1", data_value="v", code=code, **params).log_it()
    assert caplog.records[-1].getMessage() == f"RECORD FAILED\tid1\t{message}\tv"


def test_every_bibs_code_has_a_golden_line():
    bibs = {c for c in issue_codes.REGISTRY if c.startswith("BIB-")}
    assert bibs == {g[0] for g in GOLDEN} | {r[0] for r in RAISED}
