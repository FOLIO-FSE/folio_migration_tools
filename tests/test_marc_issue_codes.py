"""The shared MARC, HRID and mapper codes log the same lines the free-text calls used to."""

import i18n
import pytest

from folio_migration_tools import issue_codes
from folio_migration_tools.custom_exceptions import (
    TransformationFieldMappingError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper

AUTHORITY = (
    "authorityId mapping from $a is not supported. Data Import will fail. "
    "Use only $9 for authority id mapping in MARC-to-Instance mapping rules."
)

# code, params, expected message (the text the old free-text call produced, in English)
GOLDEN = [
    ("HRID-035-FROM-001-FAILED", {"to": "035", "fro": "001"}, "Failed to create 035 from 001"),
    ("HRID-DUPLICATE-001", {}, "Duplicate 001 for record. HRID created for record"),
    ("MARC-005-PARSE-ERROR", {"error": "x"}, "Could not parse Last transaction date from 005 x"),
    ("MARC-008-PARSE-ERROR", {"error": "x"}, "Could not parse cat date from 008 x"),
    ("MARC-NON-NUMERIC-TAG", {}, "Non-numeric tags in records"),
    ("MARC-CATALOGED-DATE-PARSE-ERROR", {"error": "x"}, "Could not parse catalogedDate: x"),
    ("MARC-AUTHORITY-ID-SUBFIELD-UNSUPPORTED", {"subfield": "a"}, AUTHORITY),
    (
        "MARC-ENTITY-PROPS-MISSING",
        {"entity": "e", "props": ["a"]},
        "Missing one or more required property in entity e (['a'])",
    ),
    ("MARC-ENTITY-TITLE-MISSING", {"entity": "e"}, "Unable to create e entity. Missing title."),
    ("MARC-CONTRIBUTOR-CODE-MAPPING-FAILED", {"subfield": "e"}, "Mapping failed for $e"),
    (
        "MARC-CONTRIBUTOR-NAME-MAPPING-FAILED",
        {"tag": "700", "subfield": "a"},
        "Mapping failed for 700 $a",
    ),
    ("MARC-RELATOR-4-MAPPING-FAILED", {}, "Mapping failed for $4"),
    ("MARC-RELATOR-E-MAPPING-FAILED", {"tag": "700"}, "Mapping failed for 700 $e"),
    (
        "MARC-8-ESCAPES-TRANSLATED",
        {},
        "MARC-8 escape sequences translated to Unicode",
    ),
    ("MARC-8-ESCAPES-UNTRANSLATED", {}, "MARC-8 escape sequences could not be translated"),
    (
        "MARC-PARSE-REPAIRED-MARC8",
        {},
        "MARC parsing issue repaired by re-decoding record as MARC-8",
    ),
    (
        "MARC-PARSE-REPAIRED-DAGGER",
        {},
        "MARC parsing issue repaired by converting MARCMaker dagger to subfield delimiter",
    ),
    (
        "MARC-PARSE-REPAIRED-LATIN1",
        {},
        "MARC parsing issue repaired by re-decoding record as Latin-1",
    ),
    ("MARC-PARSE-REPAIRED", {}, "MARC parsing issue repaired after re-decode"),
    (
        "MARC-PARSE-NOT-REPAIRED",
        {},
        "MARC parsing issue could not be repaired with configured heuristics",
    ),
    ("MARC-8-DECODING-WARNING", {}, "MARC-8 decoding warning"),
    ("MARC-TEXT-FIDELITY-WARNING", {}, "MARC text fidelity warning"),
    ("MARC-TEXT-REPLACEMENT-CHARACTER", {}, "MARC text contains replacement characters"),
    (
        "MAP-STATISTICAL-CODE-NOT-FOUND",
        {"stat_code": "s"},
        "Statistical code 's' not found in FOLIO",
    ),
]

NOTE_ALIGN = "MARC Field: f. Is mapping rules and ref data aligned?"

# Raised as exceptions: code, exception class (R record failed, F field mapping), params, message
RAISED = [
    ("MARC-LEGACY-ID-ERROR", "R", {"message": "bad id"}, "bad id"),
    ("MARC-LEGACY-ID-NOT-FOUND", "R", {}, "No legacy id found"),
    ("MARC-NO-852", "R", {}, "No 852 in record when storing new location code"),
    (
        "MARC-DUPLICATE-IDENTIFIERS",
        "R",
        {},
        "Duplicate recod identifier(s). See logs. Record Failed",
    ),
    ("MARC-LEGACY-ID-IN-MAP", "R", {}, "Legacy ID already added to Legacy Id map."),
    (
        "MARC-TARGET-NOT-IN-SCHEMA",
        "F",
        {"string": "s", "target_type": "t", "value": "v2"},
        "Target string 's' not in Schema!Check mapping file against the schema. "
        "Target type: t Value: v2",
    ),
    (
        "MARC-907-ID-MISSING",
        "R",
        {},
        "907 $y and $a is missing is missing, although they is required for this "
        "legacy ILS choice",
    ),
    ("MARC-990A-001-MISSING", "R", {}, "neither 990$a or 001 found in record."),
    (
        "MARC-001-MISSING",
        "R",
        {},
        "001 is missing, although it is required for Voyager migrations",
    ),
    (
        "MARC-IDENTIFIER-TYPE-NOT-FOUND",
        "F",
        {"names": "['a']"},
        "no matching identifier_types in ['a']",
    ),
    (
        "MARC-HOLDINGS-NOTE-TYPE-ERROR",
        "R",
        {"name": "n", "marc_field": "f"},
        "Holdings note type mapping error.\tParameter: n\t" + NOTE_ALIGN,
    ),
    (
        "MARC-CLASSIFICATION-TYPE-ERROR",
        "R",
        {"name": "n", "marc_field": "f"},
        'Classification mapping error.\tParameter: "n"\t' + NOTE_ALIGN,
    ),
    ("MARC-LOCATION-NOT-MAPPED", "R", {}, "Could not map location from legacy code"),
    ("MARC-PARSE-ERROR", "R", {"error": "boom"}, "MARC parsing error: boom"),
    (
        "MAP-UNRECOGNIZED-LEGACY-FIELD",
        "R",
        {"name": "n", "key_type": "id", "keys": "k", "exception": "x"},
        "n - folio_id (k) x is not a recognized field in the legacy data.",
    ),
    (
        "MAP-REF-DATA-ERROR",
        "R",
        {"name": "n", "key_type": "id", "keys": "k", "exception": "x"},
        "n - folio_id (k) x",
    ),
    ("MAP-REQUIRED-PROPS-EMPTY", "R", {}, "One or many required properties empty"),
    ("MAP-LEGACY-ID-EMPTY", "F", {}, "Legacy id is empty"),
    (
        "MAP-LEGACY-ID-PROPERTY-EMPTY",
        "R",
        {"names": "['a']"},
        "Could not get a value from legacy object from the property ['a']. Check mapping and data",
    ),
    ("MAP-LEGACY-ID-DUPLICATE", "R", {}, "Legacy id already generated."),
    (
        "MAP-BOOLEAN-UNINTERPRETABLE",
        "R",
        {"property_name": "p", "accepted": "['no', 'yes']"},
        "Could not interpret value as a boolean for p. Accepted values: ['no', 'yes']. Value found: ",
    ),
    (
        "MAP-BOOLEAN-CONFLICT",
        "R",
        {"property_name": "p"},
        "Conflicting boolean values for p. Values found: ",
    ),
    (
        "MAP-ENUM-VALUE-FORBIDDEN",
        "R",
        {"property_name": "p", "allowed": "['a']"},
        "Allowed values for p are ['a'] Forbidden enum value found: ",
    ),
    (
        "MAP-NOTE-TYPE-NOT-FOUND",
        "R",
        {"value": "n", "property_name": "p"},
        "Note type name 'n' not found in FOLIO for p",
    ),
    (
        "MAP-REQUIRED-SUBPROPS-MISSING",
        "F",
        {"property_path": "pp"},
        "Required properties missing in pp item",
    ),
]


@pytest.fixture
def english(report_language):
    i18n.set("locale", "en")


@pytest.mark.parametrize("code,params,message", GOLDEN)
def test_marc_code_logs_the_legacy_line(english, caplog, code, params, message):
    caplog.set_level(26)
    Helper.log_issue(code, "id1", "v", **params)
    assert caplog.records[-1].getMessage() == f"DATA ISSUE\tid1\t{message}\tv"


@pytest.mark.parametrize("code,kind,params,message", RAISED)
def test_marc_exception_code_logs_the_legacy_line(english, caplog, code, kind, params, message):
    caplog.set_level(26)
    if kind == "R":
        TransformationRecordFailedError("id1", data_value="v", code=code, **params).log_it()
        label = "RECORD FAILED"
    else:
        TransformationFieldMappingError("id1", data_value="v", code=code, **params).log_it()
        label = "FIELD MAPPING FAILED"
    assert caplog.records[-1].getMessage() == f"{label}\tid1\t{message}\tv"


def test_every_shared_code_has_a_golden_line():
    shared = {c for c in issue_codes.REGISTRY if c.startswith(("MARC-", "HRID-", "MAP-"))}
    assert shared == {g[0] for g in GOLDEN} | {r[0] for r in RAISED}
