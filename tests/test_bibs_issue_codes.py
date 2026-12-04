"""The bibs issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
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


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_bibs_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


def test_every_bibs_code_has_a_golden_line():
    bibs = {c for c in issue_codes.REGISTRY if c.startswith("BIB-")}
    assert bibs == {g[0] for g in GOLDEN}
