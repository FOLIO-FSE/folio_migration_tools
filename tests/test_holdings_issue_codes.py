"""The holdings issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.custom_exceptions import (
    TransformationFieldMappingError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper

MERGE_TEXT = (
    "Previously stored holdings key from h.tsv already exists in the previously stored "
    "Holdings. Either the files share holdings for the same key, or you have not used the "
    "same matching criterias (a,b) as you did in the previous process. Records merged"
)

# code, params, expected message (the text the old free-text call produced, in English)
GOLDEN = [
    ("HOLD-MARC-MULTIPLE-852", {}, "More than 1 852 found"),
    (
        "HOLD-MARC-MULTIPLE-004",
        {},
        "More than one linked bib (004) found in record. Using the first one",
    ),
    (
        "HOLD-LOC-MULTIPLE",
        {},
        "Space in permanentLocationId. Was this MFHD attached to multiple holdings?",
    ),
    (
        "HOLD-TYPE-UNKNOWN",
        {},
        "Holdings type mapping is 'unknown'. (leader 06 is set to 'u') Check if this is correct",
    ),
    ("HOLD-TYPE-UNMAPPED", {}, "Holdings type mapping. leader 06 was unmapped."),
    ("HOLD-MERGE-KEY-EXISTS", {"file": "h.tsv", "criteria": "a,b"}, MERGE_TEXT),
    ("HOLD-STATEMENT-PARSE-ERROR", {"message": "bad 866"}, "bad 866"),
]


NOTE = "Holdings note type mapping error.\tNote type name: n\t"

# Raised as exceptions: code, exception class, params, expected message
RAISED = [
    ("HOLD-MARC-INSTANCE-ID-NOT-MAPPED", "R", {}, "No Instance id mapped."),
    ("HOLD-OLD-INSTANCE-ID-NOT-IN-MAP", "R", {}, "Old instance id not in map"),
    ("HOLD-INSTANCE-IDS-MISSING", "R", {}, "Missing instance ids. Something is wrong."),
    (
        "HOLD-STATEMENT-NOTE-TYPE-NOT-FOUND",
        "R",
        {"name": "n"},
        NOTE + "MFHD holdings statement note type not found in FOLIO.",
    ),
    ("HOLD-NOTE-TYPE-NOT-FOUND", "R", {"name": "n"}, NOTE + "Note type not found in FOLIO."),
    ("HOLD-LEGACY-ID-NOT-FOUND", "R", {"path": "a.mrc"}, "No legacy id found in record from a.mrc"),
    (
        "HOLD-BOUNDWITH-BIB-ID-NOT-IN-MAP",
        "R",
        {},
        "Boundwith relationship map contains a BIB_ID id not in the instance id map. "
        "No boundwith holdings created for this BIB_ID.",
    ),
    ("HOLD-BIB-ID-NOT-IN-MAP", "R", {}, "Bib id not in instance id map."),
    ("HOLD-INSTANCE-ID-NOT-MAPPED", "R", {}, "No instance id mapped from"),
    (
        "HOLD-INSTANCE-ID-PARSE-ERROR",
        "R",
        {"error": "boom"},
        "Instance ID could not get parsed to array of strings boom",
    ),
    ("HOLD-NO-INSTANCE-ID-IN-ROW", "R", {}, "No instance id in parsed record"),
    (
        "HOLD-STATEMENT-LINKED-SUBFIELD-MISSING",
        "F",
        {"linked_value_tag": "866", "pattern_field": "853"},
        "subfield present in 866 but not in 853",
    ),
    (
        "HOLD-STATEMENT-SUBFIELD-8-MISSING",
        "F",
        {"tag": "853", "subfield": "8"},
        "853 subfield 8 not in field",
    ),
    ("HOLD-STATEMENT-AXZ-EMPTY", "F", {"field": "866"}, "866 a, x and z are missing or empty"),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_holdings_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


@pytest.mark.parametrize("code,kind,params,message", RAISED)
def test_holdings_exception_code_logs_the_legacy_line(english, caplog, code, kind, params, message):
    caplog.set_level(26)
    if kind == "R":
        TransformationRecordFailedError("id1", data_value="v", code=code, **params).log_it()
        label = "RECORD FAILED"
    else:
        TransformationFieldMappingError("id1", data_value="v", code=code, **params).log_it()
        label = "FIELD MAPPING FAILED"
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_holdings_code_has_a_golden_line():
    holdings = {c for c in issue_codes.REGISTRY if c.startswith("HOLD-")}
    assert holdings == {g[0] for g in GOLDEN} | {r[0] for r in RAISED}
