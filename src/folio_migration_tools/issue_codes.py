"""Stable codes for data issues.

Each issue a migration task reports has a code such as ``HOLD-LOC-UNMAPPED``. The code,
its severity and its category are stored in the report database, so tools can group and
filter issues without parsing message text. A code is never renamed or reused: if the
meaning changes, add a new code.

The severity also decides the label of the line in the data issues log: ``record_failed``
is written as ``RECORD FAILED`` and every other severity as ``DATA ISSUE``, which are the
labels the log has always used. See :func:`log_label`.
"""

from dataclasses import dataclass

SEVERITIES = ("info", "warning", "error", "record_failed")

LABEL_DATA_ISSUE = "DATA ISSUE"
LABEL_RECORD_FAILED = "RECORD FAILED"


@dataclass(frozen=True)
class IssueCode:
    """One kind of data issue.

    Attributes:
        code: The stable identifier, for example ``HOLD-LOC-UNMAPPED``.
        severity: One of ``info``, ``warning``, ``error`` or ``record_failed``.
        category: A short grouping such as ``mapping`` or ``reference-data``.
        message_key: The translation key of the message. Its parameters are the ``params``
            given when the issue is logged.
        identity_params: The names of the parameters that identify one group of issues,
            for example the unmapped location code. Issues with the same code and the same
            values for these parameters are counted together.
        measure: Optional ``(section_id, measure_key)`` of the migration report. Logging the
            issue adds one to that measure, and the report row remembers the code. The
            measure_key is a translation key or plain text, as in ``MigrationReport.add``.
    """

    code: str
    severity: str
    category: str
    message_key: str
    identity_params: tuple[str, ...] = ()
    measure: tuple[str, str] | None = None

    def __post_init__(self):
        """Reject an unknown severity."""
        if self.severity not in SEVERITIES:
            raise ValueError(f"{self.code}: unknown severity {self.severity!r}")


def _build(codes: tuple[IssueCode, ...]) -> dict[str, IssueCode]:
    registry: dict[str, IssueCode] = {}
    for issue_code in codes:
        if issue_code.code in registry:
            raise ValueError(f"Duplicate issue code {issue_code.code}")
        registry[issue_code.code] = issue_code
    return registry


# Codes are added here as tasks are converted to log issues by code.
_CODES: tuple[IssueCode, ...] = (
    IssueCode(
        "ORDER-INSTANCE-NOT-FOUND",
        "error",
        "reference-data",
        "No matching instance for bib identifier",
        measure=(
            "PurchaseOrderInstanceLinking",
            "Bib identifier not in instances_id_map, no instance linked",
        ),
    ),
    IssueCode(
        "ORDER-MATERIAL-TYPE-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.orders_material_type_not_found",
    ),
    IssueCode(
        "ORDER-QUANTITY-NOT-WHOLE",
        "record_failed",
        "mapping",
        "issues.orders_quantity_not_whole",
        ("label",),
    ),
    IssueCode(
        "ORDER-VALIDATION-FAILED",
        "record_failed",
        "validation",
        "issues.orders_validation_failed",
    ),
    IssueCode(
        "ORDER-ADDRESS-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.orders_address_not_found",
        ("property",),
    ),
    IssueCode(
        "ORDER-PO-NUMBER-INVALID",
        "record_failed",
        "validation",
        "issues.orders_po_number_invalid",
    ),
    IssueCode(
        "ORDER-ORGANIZATION-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.orders_organization_not_found",
    ),
    IssueCode(
        "ORDER-DELIMITED-VALUE-EMPTY",
        "info",
        "mapping",
        "issues.orders_delimited_value_empty",
        ("property",),
    ),
    IssueCode(
        "ORDER-ACQUISITION-UNIT-NOT-FOUND",
        "error",
        "reference-data",
        "issues.orders_acquisition_unit_not_found",
    ),
    IssueCode(
        "ORDER-PRODUCT-ID-REMOVED",
        "error",
        "mapping",
        "issues.orders_product_id_removed",
    ),
    IssueCode(
        "REQ-PATRON-NOT-FOUND",
        "record_failed",
        "reference-data",
        "No user with barcode.",
    ),
    IssueCode(
        "REQ-ITEM-NOT-FOUND",
        "record_failed",
        "reference-data",
        "No item with barcode",
    ),
    IssueCode(
        "REQ-NO-ITEM-BARCODE",
        "record_failed",
        "reference-data",
        "Request without matched item barcode",
    ),
    IssueCode(
        "REQ-NO-PATRON-BARCODE",
        "record_failed",
        "reference-data",
        "Request without matched patron barcode",
    ),
    IssueCode(
        "REQ-FAILED",
        "record_failed",
        "record",
        "issues.request_message",
    ),
    IssueCode(
        "REQ-SOURCE-INVALID",
        "record_failed",
        "record",
        "issues.request_message",
        ("message",),
    ),
    IssueCode(
        "REQ-CREATE-CLIENT-ERROR",
        "record_failed",
        "record",
        "issues.request_message",
    ),
    IssueCode(
        "REQ-CREATE-SERVER-ERROR",
        "record_failed",
        "record",
        "issues.request_message",
    ),
    IssueCode(
        "RESERVE-POST-FAILED",
        "record_failed",
        "record",
        "Failure to post reserve",
    ),
    IssueCode(
        "RESERVE-INVALID",
        "record_failed",
        "record",
        "issues.reserve_invalid",
    ),
    IssueCode(
        "REQ-CREATE-ERROR",
        "record_failed",
        "record",
        "issues.request_message",
    ),
    IssueCode(
        "REQ-USER-NOT-DEACTIVATED",
        "error",
        "reference-data",
        "User %{user_id} was activated for a request and could not be "
        "deactivated. Original expirationDate: %{expiration}",
    ),
    IssueCode(
        "CIRC-ITEM-NOT-FOUND",
        "record_failed",
        "reference-data",
        "No item found for barcode",
    ),
    IssueCode(
        "CIRC-PATRON-NOT-FOUND",
        "record_failed",
        "reference-data",
        "No patron found for barcode",
    ),
    IssueCode(
        "CIRC-PATRON-MULTIPLE",
        "record_failed",
        "reference-data",
        "Multiple patrons found for barcode",
    ),
    IssueCode(
        "CIRC-PATRON-NO-GROUP",
        "record_failed",
        "reference-data",
        "Fetched patron has no group assigned",
    ),
    IssueCode(
        "CIRC-PATRON-NO-BARCODE",
        "record_failed",
        "reference-data",
        "Fetched patron has no barcode assigned",
    ),
    IssueCode(
        "CIRC-PATRON-NO-IDENTIFIER",
        "record_failed",
        "reference-data",
        "Fetched patron has no lookupable identifier value",
    ),
    IssueCode(
        "LOAN-DUE-DATE-NOT-UTC",
        "warning",
        "mapping",
        "Provided due_date is not UTC in row=%{row}, setting tz-info to tenant "
        "timezone (%{timezone})",
    ),
    IssueCode(
        "LOAN-OUT-DATE-NOT-UTC",
        "warning",
        "mapping",
        "Provided out_date is not UTC in row=%{row}, setting tz-info to tenant "
        "timezone (%{timezone})",
    ),
    IssueCode(
        "LOAN-DUE-TIME-MISSING",
        "warning",
        "mapping",
        "Hour and minute not specified for due date in row=%{row}. Assuming "
        "end of local calendar day (23:59)...",
    ),
    IssueCode(
        "LOAN-RENEWAL-COUNT-UNRESOLVABLE",
        "warning",
        "mapping",
        "Unresolvable renewal_count was replaced with 0.",
    ),
    IssueCode(
        "LOAN-RENEWAL-COUNT-MISSING",
        "info",
        "mapping",
        "Missing renewal count was replaced with 0.",
    ),
    IssueCode(
        "LOAN-DUE-BEFORE-OUT-KEPT",
        "info",
        "mapping",
        "Due date is before out date. Legacy dates will be kept",
    ),
    IssueCode(
        "LOAN-USER-NOT-DEACTIVATED",
        "error",
        "reference-data",
        "User %{user_id} was activated for checkout and could not be "
        "deactivated. Original expirationDate: %{expiration}",
    ),
    IssueCode(
        "RECORD-UNHANDLED-EXCEPTION",
        "record_failed",
        "record",
        "issues.record_unhandled_exception",
        ("exception_type",),
    ),
    IssueCode(
        "USER-ADDRESS-PRIMARY-MULTIPLE",
        "warning",
        "mapping",
        "Too many addresses mapped as primary. Setting first one to primary.",
    ),
    IssueCode(
        "USER-ADDRESS-TYPE-MISSING",
        "error",
        "mapping",
        "personal.addresses.addressTypeId is required. Discarding address.",
    ),
    IssueCode(
        "USER-ADDRESS-TYPE-DUPLICATE",
        "error",
        "mapping",
        "Duplicate personal.addresses.addressTypeId detected. Discarding duplicate address.",
    ),
    IssueCode(
        "USER-BARCODE-DUPLICATE",
        "warning",
        "validation",
        "issues.user_duplicate_value",
        ("field",),
        measure=("GeneralStatistics", "Duplicate barcodes"),
    ),
    IssueCode(
        "USER-EXTERNAL-SYSTEM-ID-DUPLICATE",
        "warning",
        "validation",
        "issues.user_duplicate_value",
        ("field",),
        measure=("GeneralStatistics", "Duplicate external system ids"),
    ),
    IssueCode(
        "USER-USERNAME-DUPLICATE",
        "warning",
        "validation",
        "issues.user_duplicate_value",
        ("field",),
        measure=("GeneralStatistics", "Duplicate usernames"),
    ),
    IssueCode(
        "USER-CUSTOM-FIELD-DUPLICATE",
        "warning",
        "validation",
        "issues.user_duplicate_value",
        ("field",),
        measure=("GeneralStatistics", "Duplicate custom field values"),
    ),
    IssueCode(
        "ITEM-BARCODE-DUPLICATE",
        "warning",
        "mapping",
        "Duplicate barcode",
        measure=("GeneralStatistics", "Duplicate barcodes"),
    ),
    IssueCode(
        "ITEM-BOUNDWITH-HOLDINGS-NOT-FOUND",
        "error",
        "reference-data",
        "Holdings for boundwith relationship not found in holdings id map",
    ),
    IssueCode(
        "BIB-NO-245",
        "record_failed",
        "record",
        "issues.bibs_no_245",
    ),
    IssueCode(
        "BIB-999C-MISSING",
        "record_failed",
        "record",
        "issues.bibs_999c_missing",
    ),
    IssueCode(
        "BIB-ALEPH-ID-MISSING",
        "record_failed",
        "record",
        "issues.bibs_aleph_id_missing",
    ),
    IssueCode(
        "BIB-CUSTOM-ID-MISSING",
        "record_failed",
        "record",
        "issues.bibs_custom_id_missing",
        ("field",),
    ),
    IssueCode(
        "BIB-SIERRA-ID-MISSING",
        "record_failed",
        "record",
        "issues.bibs_sierra_id_missing",
    ),
    IssueCode(
        "BIB-LEADER-DELETED",
        "warning",
        "marc",
        "d in leader. Is this correct?",
    ),
    IssueCode(
        "BIB-MAIN-ENTRY-MULTIPLE",
        "warning",
        "marc",
        "Multiple main entry fields in record. Record will fail Data Import. "
        "Creating Instance anyway.",
    ),
    IssueCode(
        "BIB-TYPE-336A-UNMATCHED",
        "warning",
        "mapping",
        "instance type name (336$a) -Unsuccessful matching",
    ),
    IssueCode(
        "BIB-TYPE-336B-NOT-FOUND",
        "warning",
        "mapping",
        "issues.bibs_type_336b_not_found",
    ),
    IssueCode(
        "BIB-FORMAT-CODE-NOT-FOUND",
        "error",
        "mapping",
        "Instance format Code not found in FOLIO",
    ),
    IssueCode(
        "BIB-FORMAT-337A-338A-UNMATCHED",
        "error",
        "mapping",
        "Unsuccessful matching on 337$a and 338$a",
    ),
    IssueCode(
        "BIB-FORMAT-NO-337",
        "error",
        "mapping",
        "No corresponding 337 to 338 even though 338$b was one character",
    ),
    IssueCode(
        "BIB-FORMAT-NO-CORRESPONDING-B",
        "error",
        "mapping",
        "No corresponding $b in corresponding 338",
    ),
    IssueCode(
        "BIB-LANG-OTHER-SOURCE",
        "warning",
        "mapping",
        "Field with other Language code",
    ),
    IssueCode(
        "BIB-LANG-UNRECOGNIZED",
        "error",
        "mapping",
        "Unrecognized language codes in record",
    ),
    IssueCode(
        "HOLD-MARC-MULTIPLE-852",
        "error",
        "marc",
        "More than 1 852 found",
    ),
    IssueCode(
        "HOLD-MARC-MULTIPLE-004",
        "warning",
        "marc",
        "More than one linked bib (004) found in record. Using the first one",
    ),
    IssueCode(
        "HOLD-LOC-MULTIPLE",
        "warning",
        "reference-data",
        "Space in permanentLocationId. Was this MFHD attached to multiple holdings?",
    ),
    IssueCode(
        "HOLD-TYPE-UNKNOWN",
        "info",
        "mapping",
        "issues.holdings_type_unknown",
    ),
    IssueCode(
        "HOLD-TYPE-UNMAPPED",
        "warning",
        "mapping",
        "issues.holdings_type_unmapped",
    ),
    IssueCode(
        "HOLD-MERGE-KEY-EXISTS",
        "warning",
        "merging",
        "Previously stored holdings key from %{file} already exists in the previously stored "
        "Holdings. Either the files share holdings for the same key, or you have not used the "
        "same matching criterias (%{criteria}) as you did in the previous process. "
        "Records merged",
    ),
    IssueCode(
        "HOLD-MARC-INSTANCE-ID-NOT-MAPPED",
        "record_failed",
        "reference-data",
        "issues.holdings_marc_instance_id_not_mapped",
    ),
    IssueCode(
        "HOLD-OLD-INSTANCE-ID-NOT-IN-MAP",
        "record_failed",
        "reference-data",
        "issues.holdings_old_instance_id_not_in_map",
    ),
    IssueCode(
        "HOLD-INSTANCE-IDS-MISSING",
        "record_failed",
        "reference-data",
        "issues.holdings_instance_ids_missing",
    ),
    IssueCode(
        "HOLD-STATEMENT-NOTE-TYPE-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.holdings_statement_note_type_not_found",
        ("name",),
    ),
    IssueCode(
        "HOLD-NOTE-TYPE-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.holdings_note_type_not_found",
        ("name",),
    ),
    IssueCode(
        "HOLD-LEGACY-ID-NOT-FOUND",
        "record_failed",
        "record",
        "issues.holdings_legacy_id_not_found",
    ),
    IssueCode(
        "HOLD-BOUNDWITH-BIB-ID-NOT-IN-MAP",
        "record_failed",
        "reference-data",
        "issues.holdings_boundwith_bib_id_not_in_map",
    ),
    IssueCode(
        "HOLD-BIB-ID-NOT-IN-MAP",
        "record_failed",
        "reference-data",
        "issues.holdings_bib_id_not_in_map",
    ),
    IssueCode(
        "HOLD-INSTANCE-ID-NOT-MAPPED",
        "record_failed",
        "reference-data",
        "issues.holdings_instance_id_not_mapped",
    ),
    IssueCode(
        "HOLD-INSTANCE-ID-PARSE-ERROR",
        "record_failed",
        "mapping",
        "issues.holdings_instance_id_parse_error",
    ),
    IssueCode(
        "HOLD-NO-INSTANCE-ID-IN-ROW",
        "record_failed",
        "reference-data",
        "issues.holdings_no_instance_id_in_row",
    ),
    IssueCode(
        "HOLD-STATEMENT-LINKED-SUBFIELD-MISSING",
        "error",
        "mapping",
        "issues.holdings_statement_linked_subfield_missing",
    ),
    IssueCode(
        "HOLD-STATEMENT-SUBFIELD-8-MISSING",
        "error",
        "mapping",
        "issues.holdings_statement_subfield_8_missing",
        ("tag",),
    ),
    IssueCode(
        "HOLD-STATEMENT-AXZ-EMPTY",
        "error",
        "mapping",
        "issues.holdings_statement_axz_empty",
        ("field",),
    ),
    IssueCode(
        "HOLD-STATEMENT-PARSE-ERROR",
        "error",
        "marc",
        "issues.holdings_statement_error",
        ("message",),
    ),
    IssueCode(
        "MARC-LEGACY-ID-ERROR",
        "record_failed",
        "record",
        "issues.message",
    ),
    IssueCode(
        "MARC-LEGACY-ID-NOT-FOUND",
        "record_failed",
        "record",
        "issues.marc_legacy_id_not_found",
    ),
    IssueCode(
        "MARC-NO-852",
        "record_failed",
        "record",
        "issues.marc_no_852",
    ),
    IssueCode(
        "MARC-DUPLICATE-IDENTIFIERS",
        "record_failed",
        "record",
        "issues.marc_duplicate_identifiers",
    ),
    IssueCode(
        "MARC-LEGACY-ID-IN-MAP",
        "record_failed",
        "record",
        "issues.marc_legacy_id_in_map",
    ),
    IssueCode(
        "HRID-035-FROM-001-FAILED",
        "warning",
        "mapping",
        "Failed to create %{to} from %{fro}",
        ("to", "fro"),
    ),
    IssueCode(
        "HRID-DUPLICATE-001",
        "warning",
        "mapping",
        "Duplicate 001 for record. HRID created for record",
    ),
    IssueCode(
        "MARC-005-PARSE-ERROR",
        "warning",
        "mapping",
        "Could not parse Last transaction date from 005 %{error}",
    ),
    IssueCode(
        "MARC-008-PARSE-ERROR",
        "warning",
        "mapping",
        "Could not parse cat date from 008 %{error}",
    ),
    IssueCode(
        "MARC-NON-NUMERIC-TAG",
        "error",
        "mapping",
        "Non-numeric tags in records",
    ),
    IssueCode(
        "MARC-CATALOGED-DATE-PARSE-ERROR",
        "warning",
        "mapping",
        "Could not parse catalogedDate: %{error}",
    ),
    IssueCode(
        "MARC-AUTHORITY-ID-SUBFIELD-UNSUPPORTED",
        "info",
        "mapping",
        (
            "authorityId mapping from $%{subfield} is not supported. Data Import will fail. "
            "Use only $9 for authority id mapping in MARC-to-Instance mapping rules."
        ),
        ("subfield",),
    ),
    IssueCode(
        "MARC-ENTITY-PROPS-MISSING",
        "error",
        "mapping",
        "Missing one or more required property in entity %{entity} (%{props})",
        ("entity",),
    ),
    IssueCode(
        "MARC-ENTITY-TITLE-MISSING",
        "error",
        "mapping",
        "Unable to create %{entity} entity. Missing title.",
        ("entity",),
    ),
    IssueCode(
        "MARC-TARGET-NOT-IN-SCHEMA",
        "error",
        "mapping",
        "issues.marc_target_not_in_schema",
        ("string",),
    ),
    IssueCode(
        "MARC-907-ID-MISSING",
        "record_failed",
        "record",
        "issues.marc_907_id_missing",
    ),
    IssueCode(
        "MARC-990A-001-MISSING",
        "record_failed",
        "record",
        "issues.marc_990a_001_missing",
    ),
    IssueCode(
        "MARC-001-MISSING",
        "record_failed",
        "record",
        "issues.marc_001_missing",
    ),
    IssueCode(
        "MARC-CONTRIBUTOR-CODE-MAPPING-FAILED",
        "info",
        "reference-data",
        "Mapping failed for $%{subfield}",
        ("subfield",),
    ),
    IssueCode(
        "MARC-CONTRIBUTOR-NAME-MAPPING-FAILED",
        "info",
        "reference-data",
        "Mapping failed for %{tag} $%{subfield}",
        ("tag", "subfield"),
    ),
    IssueCode(
        "MARC-RELATOR-4-MAPPING-FAILED",
        "info",
        "reference-data",
        "Mapping failed for $4",
    ),
    IssueCode(
        "MARC-RELATOR-E-MAPPING-FAILED",
        "info",
        "reference-data",
        "Mapping failed for %{tag} $e",
        ("tag",),
    ),
    IssueCode(
        "MARC-IDENTIFIER-TYPE-NOT-FOUND",
        "error",
        "reference-data",
        "no matching identifier_types in %{names}",
        ("names",),
    ),
    IssueCode(
        "MARC-HOLDINGS-NOTE-TYPE-ERROR",
        "record_failed",
        "reference-data",
        "issues.marc_holdings_note_type_error",
        ("name",),
    ),
    IssueCode(
        "MARC-CLASSIFICATION-TYPE-ERROR",
        "record_failed",
        "reference-data",
        "issues.marc_classification_type_error",
        ("name",),
    ),
    IssueCode(
        "MARC-LOCATION-NOT-MAPPED",
        "record_failed",
        "reference-data",
        "issues.marc_location_not_mapped",
    ),
    IssueCode(
        "MARC-8-ESCAPES-TRANSLATED",
        "warning",
        "encoding",
        "MARC-8 escape sequences translated to Unicode",
    ),
    IssueCode(
        "MARC-8-ESCAPES-UNTRANSLATED",
        "error",
        "encoding",
        "MARC-8 escape sequences could not be translated",
    ),
    IssueCode(
        "MARC-PARSE-REPAIRED-MARC8",
        "warning",
        "encoding",
        "MARC parsing issue repaired by re-decoding record as MARC-8",
    ),
    IssueCode(
        "MARC-PARSE-REPAIRED-DAGGER",
        "warning",
        "encoding",
        "MARC parsing issue repaired by converting MARCMaker dagger to subfield delimiter",
    ),
    IssueCode(
        "MARC-PARSE-REPAIRED-LATIN1",
        "warning",
        "encoding",
        "MARC parsing issue repaired by re-decoding record as Latin-1",
    ),
    IssueCode(
        "MARC-PARSE-REPAIRED",
        "warning",
        "encoding",
        "MARC parsing issue repaired after re-decode",
    ),
    IssueCode(
        "MARC-PARSE-NOT-REPAIRED",
        "warning",
        "encoding",
        "MARC parsing issue could not be repaired with configured heuristics",
    ),
    IssueCode(
        "MARC-8-DECODING-WARNING",
        "error",
        "encoding",
        "MARC-8 decoding warning",
    ),
    IssueCode(
        "MARC-TEXT-FIDELITY-WARNING",
        "warning",
        "encoding",
        "MARC text fidelity warning",
    ),
    IssueCode(
        "MARC-TEXT-REPLACEMENT-CHARACTER",
        "error",
        "encoding",
        "MARC text contains replacement characters",
    ),
    IssueCode(
        "MARC-PARSE-ERROR",
        "record_failed",
        "encoding",
        "issues.marc_parse_error",
    ),
    IssueCode(
        "MAP-UNRECOGNIZED-LEGACY-FIELD",
        "record_failed",
        "mapping",
        "issues.map_unrecognized_legacy_field",
        ("name", "key_type"),
    ),
    IssueCode(
        "MAP-REF-DATA-ERROR",
        "record_failed",
        "reference-data",
        "issues.map_ref_data_error",
        ("name", "key_type"),
    ),
    IssueCode(
        "MAP-REQUIRED-PROPS-EMPTY",
        "record_failed",
        "record",
        "issues.map_required_props_empty",
    ),
    IssueCode(
        "MAP-LEGACY-ID-EMPTY",
        "error",
        "record",
        "Legacy id is empty",
    ),
    IssueCode(
        "MAP-STATISTICAL-CODE-NOT-FOUND",
        "error",
        "reference-data",
        "issues.map_statistical_code_not_found",
        ("stat_code",),
    ),
    IssueCode(
        "MAP-LEGACY-ID-PROPERTY-EMPTY",
        "record_failed",
        "record",
        "issues.map_legacy_id_property_empty",
    ),
    IssueCode(
        "MAP-LEGACY-ID-DUPLICATE",
        "record_failed",
        "record",
        "issues.map_legacy_id_duplicate",
    ),
    IssueCode(
        "MAP-BOOLEAN-UNINTERPRETABLE",
        "record_failed",
        "mapping",
        "issues.map_boolean_uninterpretable",
        ("property_name",),
    ),
    IssueCode(
        "MAP-BOOLEAN-CONFLICT",
        "record_failed",
        "mapping",
        "issues.map_boolean_conflict",
        ("property_name",),
    ),
    IssueCode(
        "MAP-ENUM-VALUE-FORBIDDEN",
        "record_failed",
        "mapping",
        "issues.map_enum_value_forbidden",
        ("property_name",),
    ),
    IssueCode(
        "MAP-NOTE-TYPE-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.map_note_type_not_found",
        ("property_name",),
    ),
    IssueCode(
        "MAP-REQUIRED-SUBPROPS-MISSING",
        "error",
        "mapping",
        "issues.map_required_subprops_missing",
        ("property_path",),
    ),
    IssueCode(
        "LOAN-DUE-BEFORE-OUT",
        "record_failed",
        "record",
        "issues.loan_due_before_out",
    ),
    IssueCode(
        "REQ-REQUIRED-PROPS-MISSING",
        "record_failed",
        "validation",
        "issues.req_required_props_missing",
    ),
    IssueCode(
        "FEE-STORE-FAILED",
        "record_failed",
        "record",
        "issues.fee_store_failed",
    ),
    IssueCode(
        "FEE-SUM-INVALID",
        "record_failed",
        "validation",
        "issues.fee_sum_invalid",
        ("property_name",),
    ),
    IssueCode(
        "FEE-USER-NOT-IN-FOLIO",
        "record_failed",
        "reference-data",
        "issues.fee_user_not_in_folio",
    ),
    IssueCode(
        "LOAN-CHECKOUT-FAILED",
        "record_failed",
        "record",
        "Loans failing during checkout",
    ),
    IssueCode(
        "LOAN-CHECKOUT-FAILED-SECOND-TRY",
        "record_failed",
        "record",
        "Loans failing during checkout, second try",
    ),
    IssueCode(
        "POST-HTTP-422",
        "record_failed",
        "validation",
        "issues.post_http_422",
    ),
    IssueCode(
        "POST-HTTP-ERROR",
        "record_failed",
        "record",
        "issues.post_http_error",
    ),
    IssueCode(
        "COURSE-STORE-FAILED",
        "record_failed",
        "record",
        "issues.fee_store_failed",
    ),
    IssueCode(
        "COURSE-LINK-IDS-FAILED",
        "record_failed",
        "record",
        "issues.course_link_ids_failed",
    ),
    IssueCode(
        "ITEM-HOLDINGS-NOT-FOUND",
        "record_failed",
        "reference-data",
        "issues.item_holdings_not_found",
    ),
    IssueCode(
        "USER-LAST-NAME-MISSING",
        "record_failed",
        "validation",
        "issues.user_last_name_missing",
    ),
    IssueCode(
        "ORG-INTERFACE-URI-MALFORMED",
        "error",
        "validation",
        "INTERFACE FAILED Malformed interface URI: %{uri}",
        measure=("MalformedInterfaceUri", "Interfaces"),
    ),
    IssueCode(
        "ORG-IDENTICAL-OBJECTS",
        "info",
        "record",
        "Identical %{object_type} objects found in multiple organizations",
        ("object_type",),
    ),
)

REGISTRY: dict[str, IssueCode] = _build(_CODES)


def get_code(code: str) -> IssueCode:
    """Look up a code.

    Raises:
        ValueError: If the code is not in the registry.
    """
    try:
        return REGISTRY[code]
    except KeyError:
        raise ValueError(f"Unknown issue code {code!r}") from None


def log_label(severity: str) -> str:
    """The label of a data issues log line for a severity."""
    if severity not in SEVERITIES:
        raise ValueError(f"Unknown severity {severity!r}")
    return LABEL_RECORD_FAILED if severity == "record_failed" else LABEL_DATA_ISSUE


# Whether data issues log lines get the code as a fifth column, set from the task configuration
_log_codes = False


def set_log_codes(enabled: bool):
    global _log_codes
    _log_codes = bool(enabled)


def log_codes_enabled() -> bool:
    return _log_codes
