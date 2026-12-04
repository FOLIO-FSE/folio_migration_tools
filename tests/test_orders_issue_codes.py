"""The orders issue codes log the same lines the free-text calls and exceptions used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.custom_exceptions import (
    TransformationFieldMappingError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper

# code, log label, params, expected message (the text the old free-text line had, in English)
GOLDEN = [
    ("ORDER-INSTANCE-NOT-FOUND", "DATA ISSUE", {}, "No matching instance for bib identifier"),
    (
        "ORDER-MATERIAL-TYPE-NOT-FOUND",
        "RECORD FAILED",
        {},
        "Material type name not found in FOLIO material types",
    ),
    (
        "ORDER-QUANTITY-NOT-WHOLE",
        "RECORD FAILED",
        {"label": "physical"},
        "Quantity is not a whole number (physical)",
    ),
    (
        "ORDER-VALIDATION-FAILED",
        "RECORD FAILED",
        {"problems": "a; b"},
        "Order would be rejected by FOLIO: a; b",
    ),
    (
        "ORDER-ADDRESS-NOT-FOUND",
        "RECORD FAILED",
        {"name": "Main", "property": "billTo"},
        "Order address name 'Main' not found in tenant settings for billTo",
    ),
    (
        "ORDER-PO-NUMBER-INVALID",
        "RECORD FAILED",
        {},
        "Purchase Order number has invalid character(s)",
    ),
    (
        "ORDER-ORGANIZATION-NOT-FOUND",
        "RECORD FAILED",
        {},
        "No matching Organization for organization identifier",
    ),
    (
        "ORDER-DELIMITED-VALUE-EMPTY",
        "FIELD MAPPING FAILED",
        {"property": "fundCode"},
        "Empty value in delimited fundCode. Nothing mapped for it",
    ),
    (
        "ORDER-ACQUISITION-UNIT-NOT-FOUND",
        "FIELD MAPPING FAILED",
        {},
        "Acquisition unit name not found in FOLIO acquisition units. Value skipped",
    ),
    (
        "ORDER-PRODUCT-ID-REMOVED",
        "FIELD MAPPING FAILED",
        {},
        "Product ID removed: missing productId or productIdType (not a FOLIO identifier type)",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,label,params,message", GOLDEN)
def test_orders_code_logs_the_legacy_line(english, caplog, code, label, params, message):
    caplog.set_level(26)
    if label == "DATA ISSUE":
        Helper.log_issue(code, "id1", "v", **params)
    else:
        error_class = (
            TransformationRecordFailedError
            if label == "RECORD FAILED"
            else TransformationFieldMappingError
        )
        error_class("id1", data_value="v", code=code, **params).log_it()
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_orders_code_has_a_golden_line():
    orders = {c for c in issue_codes.REGISTRY if c.startswith("ORDER-")}
    assert orders == {g[0] for g in GOLDEN}
