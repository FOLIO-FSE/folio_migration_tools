"""The holdings issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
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


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_holdings_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


def test_every_holdings_code_has_a_golden_line():
    holdings = {c for c in issue_codes.REGISTRY if c.startswith("HOLD-")}
    assert holdings == {g[0] for g in GOLDEN}
