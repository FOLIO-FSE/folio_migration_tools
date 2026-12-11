"""The organization transformer issue codes log the legacy lines."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

GOLDEN = [
    ("ORG-INTERFACE-URI-MALFORMED", {"uri": "x"}, "INTERFACE FAILED Malformed interface URI: x"),
    (
        "ORG-IDENTICAL-OBJECTS",
        {"object_type": "contacts"},
        "Identical contacts objects found in multiple organizations",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_organization_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


def test_every_organization_code_has_a_golden_line():
    orgs = {c for c in issue_codes.REGISTRY if c.startswith("ORG-")}
    assert orgs == {g[0] for g in GOLDEN}
