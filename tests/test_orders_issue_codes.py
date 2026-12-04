"""The orders issue codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.helper import Helper

# code, expected message (the text the old free-text call produced, in English)
GOLDEN = [("ORDER-INSTANCE-NOT-FOUND", "No matching instance for bib identifier")]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,message", GOLDEN)
def test_orders_code_logs_the_legacy_line(english, caplog, code, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v")
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


def test_every_orders_code_has_a_golden_line():
    orders = {c for c in issue_codes.REGISTRY if c.startswith("ORDER-")}
    assert orders == {g[0] for g in GOLDEN}
