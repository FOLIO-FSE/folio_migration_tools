"""The mapping rules are checked against FOLIO's reference data before the first record, and a
rule that fails a record fails only that record."""

import copy
import io
import logging

import pytest
from pymarc import Field, Indicators, Record, Subfield

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.library_configuration import (
    FileDefinition,
    FolioRelease,
    HridHandling,
    IlsFlavour,
    LibraryConfiguration,
)
from folio_migration_tools.marc_rules_transformation.conditions import Conditions
from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
    MarcFileProcessor,
)
from folio_migration_tools.marc_rules_transformation.rules_mapper_bibs import (
    DATA_IMPORT_MAPPED_TAGS,
    BibsRulesMapper,
)
from folio_migration_tools.marc_rules_transformation.rules_mapper_holdings import (
    RulesMapperHoldings,
)
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.migration_tasks.bibs_transformer import BibsTransformer
from folio_migration_tools.migration_tasks.holdings_marc_transformer import (
    HoldingsMarcTransformer,
)

from .test_infrastructure import mocked_classes


class FakeFolio:
    class_types = [{"id": "lc", "name": "LC"}]
    holding_note_types = [{"id": "prov", "name": "Provenance"}]
    identifier_types = [
        {"id": "isbn", "name": "ISBN"},
        {"id": "scn", "name": "System control number"},
        {"id": "oclc", "name": "OCLC"},
    ]
    alt_title_types = [{"id": "ut", "name": "Uniform title"}]
    subject_types = [{"id": "ts", "name": "Topical term"}]
    instance_note_types = [{"id": "gn", "name": "General note"}]
    electronic_access_relationships = [{"id": "res", "name": "Resource"}]

    def folio_get_all(self, path, key):
        assert (path, key) == ("/subject-sources", "subjectSources")
        yield {"id": "lcsh", "name": "Library of Congress Subject Headings"}


def conditions(object_type="bibs") -> Conditions:
    """A Conditions object with only what the check uses, and no FOLIO."""
    c = object.__new__(Conditions)
    c.folio = FakeFolio()
    c.ref_data_dicts = {}
    c.object_type = object_type
    return c


def rule(condition_type, parameter=None, target="x"):
    condition = {"type": condition_type}
    if parameter is not None:
        condition["parameter"] = parameter
    return {"target": target, "subfield": ["a"], "rules": [{"conditions": [condition]}]}


def entity(*parts):
    return {"entity": list(parts)}


def test_rules_naming_existing_reference_data_pass():
    conditions().validate_mapping_rules(
        {
            "050": [entity(rule("set_classification_type_id", {"name": "lc"}))],
            "020": [entity(rule("set_identifier_type_id_by_name", {"name": "ISBN"}))],
            "035": [
                entity(
                    rule(
                        "set_identifier_type_id_by_value",
                        {"names": ["System control number", "OCLC"], "oclc_regex": "x"},
                    )
                )
            ],
            "130": [entity(rule("set_alternative_title_type_id", {"name": "Uniform title"}))],
            "500": [entity(rule("set_note_type_id", {"name": "General note"}))],
            "650": [
                entity(
                    rule("set_subject_type_id", {"name": "Topical term"}),
                    rule(
                        "set_subject_source_id",
                        {"name": "Library of Congress Subject Headings"},
                    ),
                )
            ],
            # Conditions that name no reference data are not checked
            "245": [rule("trim_period, capitalize")],
            "999": [{"target": "x", "subfield": ["a"]}],
        }
    )


def test_every_missing_name_is_listed_once_with_its_tags():
    with pytest.raises(TransformationProcessError) as error:
        conditions().validate_mapping_rules(
            {
                "050": [entity(rule("set_classification_type_id", {"name": "LCC"}))],
                "090": [entity(rule("set_classification_type_id", {"name": "LCC"}))],
                "020": [entity(rule("set_identifier_type_id_by_name", {"name": "ISBN-13"}))],
                "130": [entity(rule("set_alternative_title_type_id", {"name": "Nope"}))],
                "500": [entity(rule("set_note_type_id"))],
                "650": [
                    entity(
                        rule("set_subject_type_id", {"name": "Nope"}),
                        rule("set_subject_source_id", {"name": "Nope"}),
                    )
                ],
            }
        )
    assert "not in FOLIO" in error.value.message
    assert error.value.data_value == "; ".join(
        [
            'alternative title type "Nope" (MARC 130)',
            'classification type "LCC" (MARC 050, 090)',
            'identifier type "ISBN-13" (MARC 020)',
            "instance note type: the rule gives no name (MARC 500)",
            'subject source "Nope" (MARC 650)',
            'subject type "Nope" (MARC 650)',
        ]
    )


def test_alternative_mappings_and_combined_condition_types_are_checked():
    alternative = rule("set_classification_type_id", {"name": "Nope"})
    with pytest.raises(TransformationProcessError) as error:
        conditions().validate_mapping_rules(
            {
                "050": [entity({**rule("trim"), "alternativeMapping": alternative})],
                "561": [entity(rule("trim, set_holdings_note_type_id", {"name": "Gift"}))],
            }
        )
    assert error.value.data_value == (
        'classification type "Nope" (MARC 050); holdings note type "Gift" (MARC 561)'
    )


@pytest.mark.parametrize(
    "parameter, problem",
    [
        ({"names": ["System control number", "Nope"], "oclc_regex": "x"}, 'type "Nope"'),
        ({"names": ["OCLC"], "oclc_regex": "x"}, "needs two names"),
        ({"names": ["Nope", "Also nope"]}, "none of ['Nope', 'Also nope']"),
    ],
)
def test_identifier_type_by_value(parameter, problem):
    with pytest.raises(TransformationProcessError) as error:
        conditions().validate_mapping_rules(
            {"035": [entity(rule("set_identifier_type_id_by_value", parameter))]}
        )
    assert problem in error.value.data_value


def test_identifier_type_by_value_needs_only_one_of_its_names_without_a_regex():
    conditions().validate_mapping_rules(
        {"035": [entity(rule("set_identifier_type_id_by_value", {"names": ["Nope", "OCLC"]}))]}
    )


def test_electronic_access_relationship_names_are_only_used_for_holdings():
    rules = {"856": [entity(rule("set_electronic_access_relations_id", {"name": "Nope"}))]}
    conditions("bibs").validate_mapping_rules(rules)
    with pytest.raises(TransformationProcessError):
        conditions("holdings").validate_mapping_rules(rules)


def test_only_the_given_tags_are_checked():
    rules = {"050": [entity(rule("set_classification_type_id", {"name": "Nope"}))]}
    conditions().validate_mapping_rules(rules, tags={"245"})
    with pytest.raises(TransformationProcessError):
        conditions().validate_mapping_rules(rules, tags={"050"})


def test_the_lookup_matches_the_conditions_and_warms_their_cache():
    c = conditions()
    c.validate_mapping_rules({"050": [entity(rule("set_classification_type_id", {"name": "LC"}))]})
    assert c.get_ref_data_tuple_by_name([], "class_types", "lc") == ("lc", "LC")


# The mappers


def library_configuration(folio):
    return LibraryConfiguration(
        okapi_url=folio.gateway_url,
        tenant_id=folio.tenant_id,
        okapi_username=folio.username,
        okapi_password=folio.password,
        folio_release=FolioRelease.ramsons,
        library_name="Test Run Library",
        log_level_debug=False,
        iteration_identifier="I have no clue",
        base_folder="/",
    )


def folio_with_rules(change_rules):
    """A mocked FOLIO whose bib mapping rules change_rules has changed."""
    folio = mocked_classes.mocked_folio_client()
    get = folio.folio_get_single_object
    rules = copy.deepcopy(get("/mapping-rules/marc-bib"))
    change_rules(rules)
    folio.folio_get_single_object = lambda path, *args, **kwargs: (
        rules if path == "/mapping-rules/marc-bib" else get(path, *args, **kwargs)
    )
    return folio


def bibs_mapper(folio, data_import_marc=False):
    task_configuration = BibsTransformer.TaskConfiguration(
        name="test",
        migration_task_type="BibsTransformer",
        hrid_handling=HridHandling.default,
        files=[],
        ils_flavour=IlsFlavour.tag001,
        reset_hrid_settings=False,
        data_import_marc=data_import_marc,
    )
    mapper = BibsRulesMapper(folio, library_configuration(folio), task_configuration)
    mapper.migration_report = MigrationReport()
    return mapper


def rename_classification_type(rules):
    for part in rules["050"][0]["entity"]:
        for condition in part["rules"][0].get("conditions", []) if part.get("rules") else []:
            if condition["type"] == "set_classification_type_id":
                condition["parameter"]["name"] = "No such type"


def test_bibs_mapper_checks_the_rules_when_it_is_created():
    with pytest.raises(TransformationProcessError) as error:
        bibs_mapper(folio_with_rules(rename_classification_type))
    assert error.value.data_value == 'classification type "No such type" (MARC 050)'


def test_data_import_bibs_only_checks_the_tags_it_maps():
    assert "050" not in DATA_IMPORT_MAPPED_TAGS
    bibs_mapper(folio_with_rules(rename_classification_type), data_import_marc=True)


def holdings_mapper():
    folio = mocked_classes.mocked_folio_client()
    task_configuration = HoldingsMarcTransformer.TaskConfiguration(
        name="test",
        migration_task_type="HoldingsTransformer",
        hrid_handling=HridHandling.default,
        files=[],
        ils_flavour=IlsFlavour.voyager,
        legacy_id_marc_path="001",
        location_map_file_name="",
        default_call_number_type_name="Dewey Decimal classification",
        fallback_holdings_type_id="03c9c400-b9e3-4a07-ac0e-05ab470233ed",
    )
    location_map = [{"legacy_code": "*", "folio_code": "KU/CC/DI/2"}]
    return RulesMapperHoldings(
        folio, location_map, task_configuration, library_configuration(folio), {}, [], []
    )


def test_holdings_mapper_checks_the_rules_with_the_supplemental_rules():
    holdings_mapper().integrate_supplemental_mfhd_mappings()
    mapper = holdings_mapper()
    supplemental = {
        "563": [entity(rule("set_holdings_note_type_id", {"name": "No such note type"}))]
    }
    with pytest.raises(TransformationProcessError) as error:
        mapper.integrate_supplemental_mfhd_mappings(supplemental)
    assert error.value.data_value == 'holdings note type "No such note type" (MARC 563)'


# A rule that fails the record


def bib_record():
    record = Record()
    record.add_field(Field(tag="001", data="bib1"))
    record.add_field(Field(tag="008", data="200101s2020    xx            000 0 eng d"))
    record.add_field(
        Field(tag="245", indicators=Indicators("0", "0"), subfields=[Subfield("a", "A title")])
    )
    record.add_field(
        Field(
            tag="050",
            indicators=Indicators("0", "0"),
            subfields=[Subfield("a", "QA76"), Subfield("b", ".X1")],
        )
    )
    record.add_field(
        Field(tag="500", indicators=Indicators(" ", " "), subfields=[Subfield("a", "A note")])
    )
    return record


@pytest.fixture
def mapper():
    return bibs_mapper(mocked_classes.mocked_folio_client())


def failing_rule(mapper, monkeypatch, error):
    """Make the 050 classification type condition raise error."""

    def raise_error(*args):
        raise error

    monkeypatch.setattr(mapper.conditions, "condition_set_classification_type_id", raise_error)
    mapper.conditions.condition_cache.clear()


def test_a_rule_that_fails_the_record_fails_it(mapper, monkeypatch):
    failing_rule(
        mapper,
        monkeypatch,
        TransformationRecordFailedError("bib1", code="MARC-CLASSIFICATION-TYPE-ERROR", name="LC"),
    )
    with pytest.raises(TransformationRecordFailedError) as error:
        mapper.parse_record(bib_record(), FileDefinition(file_name="f.mrc"), ["bib1"])
    assert error.value.code == "MARC-CLASSIFICATION-TYPE-ERROR"
    assert "MARCField: =050  00$aQA76$b.X1" in str(error.value.data_value)


def test_a_failing_rule_in_a_field_mapping_fails_the_record(mapper, monkeypatch):
    """Before, a field mapping (not an entity) dropped the field and wrote the record."""
    failing_rule(
        mapper,
        monkeypatch,
        TransformationRecordFailedError("bib1", code="MARC-CLASSIFICATION-TYPE-ERROR", name="LC"),
    )
    mapper.mappings = {
        **mapper.mappings,
        "500": [rule("set_classification_type_id", {"name": "LC"}, "administrativeNotes")],
    }
    with pytest.raises(TransformationRecordFailedError) as error:
        mapper.parse_record(bib_record(), FileDefinition(file_name="f.mrc"), ["bib1"])
    assert error.value.code == "MARC-CLASSIFICATION-TYPE-ERROR"


def test_an_unexpected_error_in_a_rule_fails_the_record(mapper, monkeypatch):
    failing_rule(mapper, monkeypatch, KeyError("name"))
    exceptions_before = mapper.num_exceptions
    with pytest.raises(TransformationRecordFailedError) as error:
        mapper.parse_record(bib_record(), FileDefinition(file_name="f.mrc"), ["bib1"])
    assert error.value.code == "RECORD-UNHANDLED-EXCEPTION"
    assert error.value.params["exception_type"] == "KeyError"
    assert error.value.index_or_id == "bib1"
    assert mapper.num_exceptions == exceptions_before + 1


def test_too_many_unexpected_errors_in_rules_stop_the_run(mapper, monkeypatch):
    failing_rule(mapper, monkeypatch, KeyError("name"))
    mapper.num_exceptions = mapper.library_configuration.generic_exception_threshold
    with pytest.raises(SystemExit):
        mapper.parse_record(bib_record(), FileDefinition(file_name="f.mrc"), ["bib1"])


def test_the_processor_fails_only_that_record(mapper, monkeypatch, caplog):
    """Before, the record failed with a TypeError that stopped the whole run."""
    failing_rule(
        mapper,
        monkeypatch,
        TransformationRecordFailedError("bib1", code="MARC-CLASSIFICATION-TYPE-ERROR", name="LC"),
    )
    processor = object.__new__(MarcFileProcessor)
    processor.mapper = mapper
    processor.records_count = 0
    processor.failed_records_count = 0
    processor.failed_records_transformation_file = io.BytesIO()
    with caplog.at_level(logging.ERROR):
        with pytest.raises(TransformationRecordFailedError) as error:
            processor.process_record(0, bib_record(), FileDefinition(file_name="f.mrc"))
    assert error.value.code == "MARC-CLASSIFICATION-TYPE-ERROR"
    assert processor.failed_records_count == 1
    assert processor.failed_records_transformation_file.getvalue()
    # A data issue: no stack trace in the task log
    assert not any(r.exc_info for r in caplog.records)
