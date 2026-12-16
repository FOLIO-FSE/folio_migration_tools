import io
import json
import logging
import re
from unittest.mock import Mock

import pymarc
import pytest
from folio_uuid.folio_namespaces import FOLIONamespaces
from folio_uuid.folio_uuid import FolioUUID
from lxml import etree
from pymarc import MARCReader

LOGGER = logging.getLogger(__name__)
LOGGER.propagate = True

from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.library_configuration import FileDefinition
from folio_migration_tools.library_configuration import FolioRelease
from folio_migration_tools.library_configuration import HridHandling
from folio_migration_tools.library_configuration import IlsFlavour
from folio_migration_tools.library_configuration import LibraryConfiguration
from folio_migration_tools.mapper_base import MapperBase
from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
    MarcFileProcessor,
)
from folio_migration_tools.marc_rules_transformation.rules_mapper_bibs import (
    BibsRulesMapper,
)
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.migration_tasks.bibs_transformer import BibsTransformer
from .test_infrastructure import mocked_classes

xpath_245 = "//marc:datafield[@tag='245']"
# flake8: noqa


@pytest.fixture(autouse=True)
def mapper(pytestconfig) -> BibsRulesMapper:
    print("mapper was called")
    folio = mocked_classes.mocked_folio_client()
    lib = LibraryConfiguration(
        okapi_url=folio.gateway_url,
        tenant_id=folio.tenant_id,
        okapi_username=folio.username,
        okapi_password=folio.password,
        folio_release=FolioRelease.ramsons,
        library_name="Test Run Library",
        log_level_debug=False,
        iteration_identifier="I have no clue",
        base_folder="/",
        multi_field_delimiter="^-^",
    )
    conf = BibsTransformer.TaskConfiguration(
        name="test",
        migration_task_type="BibsTransformer",
        hrid_handling=HridHandling.default,
        files=[],
        ils_flavour=IlsFlavour.sierra,
        reset_hrid_settings=False,
        data_import_marc=False,
        create_source_records=True
    )
    statistical_codes_map = [
        {"folio_code": "compfiles", "legacy_stat_code": "998_c:compfiles"},
        {"folio_code": "ebooks", "legacy_stat_code": "998_b:ebooks"},
        {"folio_code": "vidstream", "legacy_stat_code": "003:FoD"},
        {"folio_code": "arch", "legacy_stat_code": "998_a:arch"},
        {"folio_code": "audstream", "legacy_stat_code": "998_a:audstream"},
        {"folio_code": "XOCLC", "legacy_stat_code": "990:xoclc"},
        {"folio_code": "withdrawn", "legacy_stat_code": "withdrawn"},
        {"folio_code": "audstream", "legacy_stat_code": "*"},
    ]
    return BibsRulesMapper(folio, lib, conf, statistical_codes_map)

@pytest.fixture
def simple_mapper() -> BibsRulesMapper:
    folio = mocked_classes.mocked_folio_client()
    lib = LibraryConfiguration(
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
    conf = BibsTransformer.TaskConfiguration(
        name="test",
        migration_task_type="BibsTransformer",
        hrid_handling=HridHandling.default,
        files=[],
        ils_flavour=IlsFlavour.voyager,
        reset_hrid_settings=False,
        data_import_marc=True,
    )
    return BibsRulesMapper(folio, lib, conf)

def default_map(file_name, xpath, the_mapper: BibsRulesMapper):
    ns = {
        "marc": "https://www.loc.gov/MARC21/slim",
        "oai": "https://www.openarchives.org/OAI/2.0/",
    }
    file_path = f"./tests/test_data/default/{file_name}"
    record = pymarc.parse_xml_to_array(file_path)[0]
    file_def = FileDefinition(file_name="", discovery_suppressed=False, staff_suppressed=False)
    result = the_mapper.parse_record(record, file_def, ["legacy_id"])[0]
    # the_mapper.perform_additional_parsing(result, record, ["legacy_id"], file_def)
    root = etree.parse(file_path)
    data = ""
    for element in root.xpath(xpath, namespaces=ns):
        data = " ".join([data, str(etree.tostring(element, pretty_print=True), "utf-8")])
    # print(json.dumps(rec, indent=4, sort_keys=True))
    return [result, data]


def default_map_suppression(file_name, xpath, the_mapper):
    ns = {
        "marc": "https://www.loc.gov/MARC21/slim",
        "oai": "https://www.openarchives.org/OAI/2.0/",
    }
    file_path = f"./tests/test_data/default/{file_name}"
    record = pymarc.parse_xml_to_array(file_path)[0]
    file_def = FileDefinition(file_name="", discovery_suppressed=True, staff_suppressed=True)
    result = the_mapper.parse_record(record, file_def, ["legacy_id"])[0]
    root = etree.parse(file_path)
    data = ""
    for element in root.xpath(xpath, namespaces=ns):
        data = " ".join([data, str(etree.tostring(element, pretty_print=True), "utf-8")])
    # print(json.dumps(rec, indent=4, sort_keys=True))
    return [result, data]


def test_force_create_source_records_false(simple_mapper):
    assert simple_mapper.create_source_records == False


def test_create_source_records_true_config(mapper):
    assert mapper.create_source_records == True


def test_field_empty_856_and_082(mapper):
    record = default_map("test_empty_856_and_082.xml", xpath_245, mapper)
    assert "electronicAccess" not in record[0]
    assert "classifications" not in record[0]


def test_missing_856_and_082(mapper):
    record = default_map("test_missing_856_and_082.xml", xpath_245, mapper)
    assert "electronicAccess" not in record[0]
    assert "classifications" not in record[0]


def test_mapped_cat_date_from_998_B(mapper: BibsRulesMapper):
    temp_mappings = mapper.mappings.get("998", {})
    mapper.task_configuration.parse_cataloged_date = True
    mapper.mappings["998"] = [
        {
            "rules": [{"conditions": [{"type": "trim_period, trim"}]}],
            "target": "catalogedDate",
            "subfield": ["b"],
            "description": "Cataloged Date",
        }
    ]
    record = default_map("test_998_b_cat_date.xml", xpath_245, mapper)
    assert record[0]["catalogedDate"] == "1993-06-23"


def test_mapped_cat_date_from_998_B_configuration_defaults(mapper: BibsRulesMapper):
    temp_mappings = mapper.mappings.get("998", {})
    mapper.mappings["998"] = [
        {
            "rules": [{"conditions": [{"type": "trim_period, trim"}]}],
            "target": "catalogedDate",
            "subfield": ["b"],
            "description": "Cataloged Date",
        }
    ]
    record = default_map("test_998_b_cat_date.xml", xpath_245, mapper)
    assert record[0]["catalogedDate"] == "06-23-93"


def test_non_suppression(mapper):
    record = default_map("test1.xml", xpath_245, mapper)
    assert record[0]["staffSuppress"] == False
    assert record[0]["discoverySuppress"] == False


def test_suppression(mapper):
    record = default_map_suppression("test1.xml", xpath_245, mapper)
    assert record[0]["staffSuppress"] == True
    assert record[0]["discoverySuppress"] == True


def test_admin_note(mapper):
    record = default_map("test1.xml", xpath_245, mapper)
    assert MapperBase.legacy_id_template in record[0]["administrativeNotes"][0]
    assert "legacy_id" in record[0]["administrativeNotes"][0]


def test_admin_note_disabled(mapper: BibsRulesMapper):
    mapper.task_configuration.add_administrative_notes_with_legacy_ids = False
    record = default_map("test1.xml", xpath_245, mapper)
    assert "administrativeNotes" not in record[0]


def test_simple_title(mapper):
    record = default_map("test1.xml", xpath_245, mapper)
    instance_identifiers = {"a", "b"}
    assert "Modern Electrosynthetic Methods in Organic Chemistry" == record[0]["title"]

    with pytest.raises(TransformationRecordFailedError):
        MarcFileProcessor.get_valid_folio_record_ids(
            ["a", "b"], instance_identifiers, MigrationReport()
        )


def test_simple_title2(mapper):
    record = default_map("test1.xml", xpath_245, mapper)
    instance_identifiers = {"c", "d"}
    ids = MarcFileProcessor.get_valid_folio_record_ids(
        ["a", "b"], instance_identifiers, MigrationReport()
    )

    assert "a" in ids
    assert "b" in ids


def test_simple_title3(mapper):
    record = default_map("test1.xml", xpath_245, mapper)
    instance_identifiers = {"b", "c", "d"}
    ids = MarcFileProcessor.get_valid_folio_record_ids(
        ["a", "b"], instance_identifiers, MigrationReport()
    )

    assert ids == ["a"]


def test_multiple336s(mapper):
    xpath = "//marc:datafield[@tag='336']"
    record = default_map("test_multiple_336.xml", xpath, mapper)
    assert "8105bd44-e7bd-487e-a8f2-b804a361d92f" in record[0]["instanceTypeId"]


def test_strange_isbn(mapper):
    xpath = "//marc:datafield[@tag='020']"
    record = default_map("isbn_c.xml", xpath, mapper)
    assert record[0].get("identifiers", None)
    identifiers = list(f["identifierTypeId"] for f in record[0]["identifiers"])
    assert all(identifiers)
    for i in identifiers:
        assert 1 == len(str.split(i))


def test_should_create_a_composed_title_245_with_the_a_b_k_n_p_subfields(mapper):
    record = default_map("test_composed_title.xml", xpath_245, mapper)
    # self.assertFalse('/' in record['title'])
    assert (
        "The wedding collection. Volume 4, Love will be our home: 15 songs of love and commitment. / Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."
        == record[0]["title"]
    )


def test_should_match_246_to_alternative_titles(mapper):
    xpath = "//marc:datafield[@tag='130' or @tag='222' or @tag='240' or @tag='246' or @tag='247']"

    record = default_map("test3.xml", xpath, mapper)
    title = "Engineering identities, epistemologies and values"
    alt_titles = [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    assert title in alt_titles


def test_should_match_130_to_alternative_titles(mapper):
    xpath = "//marc:datafield[@tag='130' or @tag='222' or @tag='240' or @tag='246' or @tag='247']"

    record = default_map("test4.xml", xpath, mapper)
    title = "Les cahiers d'urbanisme"
    alt_titles = [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    assert title in alt_titles


def test_should_match_246_to_alternative_titles_when_there_is_also_130(mapper):
    xpath = "//marc:datafield[@tag='130' or @tag='222' or @tag='240' or @tag='246' or @tag='247']"

    record = default_map("test4.xml", xpath, mapper)
    title = "Cahiers d'urbanisme et d'aménagement du territoire"
    alt_titles = [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    assert title in alt_titles


def deprecated_test_should_match_222_to_alternative_titles_when_there_is_also_130(mapper):
    xpath = "//marc:datafield[@tag='130' or @tag='222' or @tag='240' or @tag='246' or @tag='247']"

    record = default_map("test4.xml", xpath, mapper)
    title = "Urbana tidskrifter"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    title = "Cahiers d'urbanisme et d'aménagement du territoire 57/58/59"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    title = "Les cahiers d'urbanisme"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]


def test_should_add_editions_250_to_the_editions_list_and_enforce_unique(mapper):
    xpath = "//marc:datafield[@tag='250']"
    record = default_map("test_editions.xml", xpath, mapper)
    editions_stmts = ["8. uppl", "[Revised]"]
    for stmt in editions_stmts:
        assert stmt in record[0]["editions"]


def test_should_add_languages_041_a_to_the_languages_list_ignores_non_iso_languages(mapper):
    xpath = "//marc:datafield[@tag='041']"
    record = default_map("test_multiple_languages.xml", xpath, mapper)
    lang_codes = ["eng", "ger", "fre", "ita"]
    should_not_be_there = ["en_US", "###", "zxx"]
    for lang_code in should_not_be_there:
        assert lang_code not in record[0]["languages"]
    for lang_code in lang_codes:
        assert lang_code in record[0]["languages"]
    lang_order = {lang: idx for idx, lang in enumerate(record[0]["languages"])}
    assert lang_order["fre"] == 0
    assert lang_order["ger"] == 1
    assert lang_order["eng"] == 2
    assert lang_order["ita"] == 3


def test_should_add_language_found_in_008_where_there_is_no_041(mapper):
    xpath = "//marc:controlfield[@tag='008']"
    record = default_map("test_language_in_008.xml", xpath, mapper)
    assert "fre", record[0]["languages"]


def test_should_add_physical_descriptions_300_abce(mapper):
    xpath = "//marc:datafield[@tag='300']"
    record = default_map("test_physical_descriptions.xml", xpath, mapper)
    phy_des = "xxxiv, 416 pages illustrations 24 cm."
    assert phy_des in record[0]["physicalDescriptions"]


def test_index_title(mapper):
    record = default_map("test_index_title.xml", xpath_245, mapper)
    assert "Cahiers d'urbanisme" == record[0]["indexTitle"]


def test_should_add_all_types_of_alternative_titles_130_222_240_246_247(mapper):
    xpath = "//marc:datafield[@tag='130' or @tag='222' or @tag='240' or @tag='246' or @tag='247']"

    record = default_map("test_alternative_titles.xml", xpath, mapper)
    title = "Engineering identities, epistemologies and values remainder title"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    title = "Medical world news annual review of medicine"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    title = "Laws, etc. (Laws of Kenya : 1948)"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]
    title = "Star is born (Motion picture : 1954)"
    assert title in [t["alternativeTitle"] for t in record[0]["alternativeTitles"]]


def test_should_add_identifiers_010_019_020_022_024_028_035(mapper):
    xpath = "//marc:datafield[@tag='010' or @tag='020' or @tag='022' or @tag='024' or @tag='028' or @tag='035' or @tag='019']"
    record = default_map("test_identifiers.xml", xpath, mapper)

    expected_concatenated_identifiers = [
        ["9780307264755", "9780307264766", "9780307264777"],
        ["0027-3473", "1560-15605", "0046-2254"],
        ["a 1", "a 2"],
    ]
    expected_identifiers = [
        "(OCoLC)ocn898162644",
        "19049386",
        "PJC 222013 Paris Jazz Corner Productions",
        "1234-1231",
        "62874189",
        "2008011507",
        "9780307264787",
        "9780071842013 (paperback) 200 SEK",
        "0071842012 (paperback)",
        "0376-4583",
        "1234-1232",
        "7822183031",
        "M011234564",
        "(OCoLC)898162644",
        "a only",
        "z only",
    ]

    ids_in_rec = list([id["value"] for id in record[0]["identifiers"]])

    for id in expected_identifiers:
        assert id in ids_in_rec
    assert "0027-3475 0027-3476" in ids_in_rec or "0027-3476 0027-3475" in ids_in_rec

    folio_uuid_pattern = r"^[0-9a-fA-F]{8}-[0-9a-fA-F]{4}-[1-5][0-9a-fA-F]{3}-[89abAB][0-9a-fA-F]{3}-[0-9a-fA-F]{12}$"

    type_ids_in_recs = list([id["identifierTypeId"] for id in record[0]["identifiers"]])
    assert all(re.match(folio_uuid_pattern, type_id) for type_id in type_ids_in_recs)
    identifiers = [f["value"] for f in record[0]["identifiers"]]
    assert all(identifiers), json.dumps(identifiers, indent=4)

    for i in type_ids_in_recs:
        assert len(str.split(i)) == 1


def test_should_add_series_statements_800_810_811_830_440_490_to_series_list(mapper):
    xpath = "//marc:datafield[@tag='800' or @tag='810' or @tag='830' or @tag='440' or @tag='490' or @tag='811']"
    record = default_map("test_series.xml", xpath, mapper)
    series_values = [s["value"] for s in record[0]["series"]]
    # 800
    assert "Joyce, James, 1882-1941. James Joyce archive" in series_values
    # 810
    assert "United States. Dept. of the Army. Field manual", series_values
    # 811
    assert (
        "International Congress of Nutrition (11th : 1978 : Rio de Janeiro, Brazil). Nutrition and food science ; v. 1"
        in series_values
    )  # 830
    assert "Philosophy of engineering and technology ; v. 21" in series_values
    assert (
        "American university studies. Foreign language instruction ; vol. 12" in series_values
    )  # 440

    # 490
    """assert "Pediatric clinics of North America ; v. 2, no. 4", record[0]["series"]   )"""


def test_should_add_contributor_type_text_(mapper):
    xpath = "//marc:datafield[@tag='100' or @tag='111']"
    record = default_map("test_contributors_text.xml", xpath, mapper)
    contributor_type_texts = [c.get("contributorTypeText", "") for c in record[0]["contributors"]]

    assert "Hackathon" in contributor_type_texts
    assert "Coolest kid on the block." in contributor_type_texts


def test_should_add_contributors_100_111_700_to_the_contributors_list(mapper):
    xpath = "//marc:datafield[@tag='100' or @tag='111' or @tag='700']"
    record = default_map("test_contributors.xml", xpath, mapper)
    contributors = [c["name"] for c in record[0]["contributors"]]

    assert "Chin, Stephen, 1977-" in contributors
    assert "Presthus, Robert Vance" in contributors
    assert "Lous, Christian Carl, 1724-1804" in contributors
    assert "Weaver, James L" in contributors
    assert "Wolfcon Durham 2018" in contributors
    assert "Kyōto Daigaku. Genshiro Jikkenjo. Senmon Kenkyūkai (2013 January 25)" in contributors

    assert "Tupera Tupera (Firm)" in contributors


def test_should_add_classifications_050_082_090_086_to_the_classifications_list(mapper):
    xpath = "//marc:datafield[@tag='050' or @tag='082' or @tag='090' or @tag='086']"
    record = default_map("test_classifications.xml", xpath, mapper)
    classes = [c["classificationNumber"] for c in record[0]["classifications"]]

    assert "TK7895.E42 C45 2016", classes
    assert "004.165 C4412r 2015", classes
    assert "HV6089 .M37 1989a", classes
    assert "ITC 1.12:TA-503 (A)-18 AND 332-279", classes


def test_should_add_subjects_600_610_611_630_647_648_650_651_to_the_subjects_list(mapper):
    xpath = "//marc:datafield[@tag='600' or @tag='610' or @tag='611' or @tag='630' or @tag='647' or @tag='648' or @tag='650' or @tag='651']"
    record = default_map("test_subjects.xml", xpath, mapper)
    subject_values = [s["value"] for s in record[0]["subjects"]]
    assert (
        "Kougeas, Sōkr. V. IV Diogenes, Emperor of the East, active 1068-1071. (Sōkratēs V.)"
        in subject_values
    )  # with self.subTest("610$abcdn"):
    assert "Frederick II, King of Prussia, 1712-1786. No. 2" in subject_values
    assert (
        "Mississippi Valley Sanitary Fair (Venice, Italy). (1864 : ǂc Saint Louis, Mo.). Freedmen and Union Refugees' Department"
        in subject_values
    )
    assert (
        "B.J. and the Bear. (1906) 1998. [medium] Manuscript. English New International [title]"
        in subject_values
    )
    assert "Twentieth century--Social life and customs" in subject_values
    assert "Engineering--Philosophy", subject_values
    assert "Aix-en-Provence (France)--Philosophy.--Early works to 1800" in subject_values


def test_should_add_publications_260_abc_264_abc_to_the_publications_list(mapper):
    xpath = "//marc:datafield[@tag='260' or @tag='264']"
    record = default_map("test_publications.xml", xpath, mapper)
    publication = {
        "publisher": "Elsevier",
        "place": "New York, N.Y",
        "dateOfPublication": "1984",
    }
    assert publication in record[0]["publication"]
    # with self.subTest("264$abc"):
    publication = {
        "publisher": "Springer",
        "place": "Cham",
        "dateOfPublication": "[2015]",
        "role": "Publication",
    }
    assert publication in record[0]["publication"]


def test_should_add_publication_frequency_310_ab_321_ab_to_the_publication_frequency_list(mapper):
    xpath = "//marc:datafield[@tag='310' or @tag='321']"
    record = default_map("test_publication_frequency.xml", xpath, mapper)
    assert 2 == len(record[0]["publicationFrequency"])
    # with self.subTest("310$ab"):
    assert "Varannan månad, 1983-" in record[0]["publicationFrequency"]
    # with self.subTest("321$ab"):
    assert "Monthly, Mar. 1972-Dec. 1980" in record[0]["publicationFrequency"]


def test_should_add_publication_range_362_a_to_the_publication_range_list(mapper):
    xpath = "//marc:datafield[@tag='362']"
    record = default_map("test_publication_range.xml", xpath, mapper)
    assert 1 == len(record[0]["publicationRange"])
    assert "No 1-" in record[0]["publicationRange"]


def test_should_add_notes_500_510_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='500' or @tag='501' or @tag='502' or @tag='504' or @tag='505' or @tag='506' or @tag='508' or @tag='510']"

    record = default_map("test_notes_50x.xml", xpath, mapper)

    notes = [note["note"] for note in record[0]["notes"]]
    so = [note["staffOnly"] for note in record[0]["notes"]]
    print(so)
    for s in so:
        assert isinstance(s, bool)
    assert '"Embedded application development for home and industry."--Cover' in notes

    assert (
        "Cotsen copy: Published plain red wrappers with first and last leaves pasted to interior wrappers. NjP"
        in notes
    )

    assert (
        "With: Humiliations follow'd with deliverances. Boston : Printed by B. Green; J. Allen for S. Philips, 1697. Bound together subsequent to publication. DLC"
        in notes
    )

    assert "M. Eng. University of Louisville 2013" in notes
    assert "Includes bibliographical references. 19" in notes
    assert "Classified" in notes
    assert "Not drawn to scale" in notes
    assert "Film editor, Martyn Down ; consultant, Robert F. Miller" in notes
    assert "Film editor, Martyn Down ; consultant, Robert F. Miller" in notes
    assert "Index medicus, 0019-3879, v1n1, 1984-" in notes
    assert "Includes bibliographical references. 19" in notes
    assert "Classified" in notes
    assert "Not drawn to scale" in notes
    assert "Film editor, Martyn Down ; consultant, Robert F. Miller" in notes
    assert "Film editor, Martyn Down ; consultant, Robert F. Miller" in notes
    assert "Index medicus, 0019-3879, v1n1, 1984-" in notes


def test_should_add_notes_511_518_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='511' or @tag='513' or @tag='514' or @tag='515' or @tag='516' or @tag='518']"

    record = default_map("test_notes_51x.xml", xpath, mapper)

    notes = [note["note"] for note in record[0]["notes"]]
    assert "Marshall Moss, violin ; Neil Roberts, harpsichord" in notes
    assert "Quarterly technical progress report; January-April 1, 1977" in notes
    assert (
        "The map layer that displays Special Feature Symbols shows the approximate location of small (less than 2 acres in size) areas of soils... Quarter quadrangles edited and joined internally and to surrounding quads. All known errors corrected. The combination of spatial linework layer, Special Feature Symbols layer, and attribute data are considered a complete SSURGO dataset. The actual on ground transition between the area represented by the Special Feature Symbol and the surrounding soils generally is very narrow with a well defined edge. The center of the feature area was compiled and digitized as a point. The same standards for compilation and digitizing used for line data were applied to the development of the special feature symbols layer"
        in notes
    )

    assert "Designation New series dropped with volume 38, 1908" in notes
    assert "Numeric (Summary statistics)" in notes
    assert "3rd work 1981 November 25 Neues Gewandhaus, Leipzig" in notes


def test_should_add_notes_520_525_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='520' or @tag='522' or @tag='524' or @tag='525']"

    record = default_map("test_notes_52x.xml", xpath, mapper)

    notes = [note["note"] for note in record[0]["notes"]]
    assert (
        '"Create embedded projects for personal and professional applications. Join the Internet of Things revolution with a project-based approach to building embedded Java applications. Written by recognized Java experts, this Oracle Press guide features a series of low-cost, DIY projects that gradually escalate your development skills. Learn how to set up and configure your Raspberry Pi, connect external hardware, work with the NetBeans IDE, and write and embed powerful Java applications. Raspberry Pi with Java: Programming the Internet of Things (IoT) covers hobbyist as well as professional home and industry applications."--Back cover'
        in notes
    )

    assert "County-level data from Virginia" in notes
    assert "Dakota usc" in notes
    assert "Supplements accompany some issues" in notes


def test_should_add_notes_530_534_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='530' or @tag='532' or @tag='533' or @tag='534']"

    record = default_map("test_notes_53x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert "Available on microfiche" in notes
    assert "Closed captioning in English" in notes
    assert (
        "Electronic reproduction. Cambridge, Mass. Harvard College Library Digital Imaging Group, 2003 (Latin American pamphlet digital project at Harvard University ; 0005). Electronic reproduction from microfilm master negative produced by Harvard College Library Imaging Services. MH"
        in notes
    )

    assert "Originally issued: Frederick, John. Luck. Published in: Argosy, 1919" in notes


def test_should_add_notes_540_546_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='540' or @tag='541' or @tag='542' or @tag='544' or @tag='545' or @tag='546']"

    record = default_map("test_notes_54x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert (
        "Recorded radio programs There are copyright and contractual restrictions applying to the reproduction of most of these recordings; Department of Treasury; Treasury contracts 7-A130 through 39-A179"
        in notes
    )

    assert (
        "5 diaries 25 cubic feet; Merriwether, Stuart; 458 Yonkers Road, Poughkeepsie, NY 12601; Purchase at auction; 19810924; 81-325; Jonathan P. Merriwether Estate; $7,850"
        in notes
    )

    assert (
        "Duchess Foods Government of Canada Copyright Services, Library and Archives Canada, Ottawa, Ont. Copyright 1963, par la Compagnie Canadienne de l'Exposition Universelle de 1967 1963 1963 Duchess Foods under copyright protection through Dec. 31, 2013 published ǂn Copyright not renewable. This work will enter the public domain on Jan. 1, 2014 Nov. 2010 Canada CaQMCCA Canada Copyright Services, Library and Archives Canada"
        in notes
    )

    assert (
        "Correspondence files; Burt Barnes papers; Also located at; State Historical Society of Wisconsin"
        in notes
    )

    assert (
        "The Faribault State School and Hospital provided care, treatment, training, and a variety of other services to mentally retarded individuals and their families. It was operated by the State of Minnesota from 1879 to 1998 under different administrative structures and with different names. A more detailed history of the Hospital may be found at http://www.mnhs.org/library/findaids/80881.html"
        in notes
    )

    assert "Marriage certificate German; Fraktur" in notes


def test_should_add_notes_550_556_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='550' or @tag='552' or @tag='555' or @tag='556']"

    record = default_map("test_notes_55x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert "Organ of the Potomac-side Naturalists' Club" in notes
    assert (
        "NYROADS The roads of New York, none NYROADS_TYPE The road types of New York, none 1 Interstate Highway, none 1-4 New York Road Types, none 1999010-19990201 unknown irregular"
        in notes
    )

    assert (
        "Finding aid Available in repository and on Internet; Folder level control; http://digital.library.pitt.edu/cgi-bin/f/findaid/findaid-idx?type=simple;c=ascead;view=text;subview=outline;didno=US-PPiU-ais196815"
        in notes
    )

    assert (
        "Disaster recovery : a model plan for libraries and information centers. 0959328971"
        in notes
    )


def test_should_parse_mode_of_issuance_correctly(mapper):
    xpath = "//marc:leader"
    # "m"):
    record = default_map("test1.xml", xpath, mapper)
    moi = record[0]["modeOfIssuanceId"]

    assert "9d18a02f-5897-4c31-9106-c9abb5c7ae8b" == moi

    # "s"):
    record = default_map("test4.xml", xpath, mapper)
    moi = record[0]["modeOfIssuanceId"]

    assert "068b5344-e2a6-40df-9186-1829e13cd344" == moi


def test_should_add_notes_561_567_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='561' or @tag='562' or @tag='563' or @tag='565' or @tag='567']"
    record = default_map("test_notes_56x.xml", xpath, mapper)
    notes = list([note["note"] for note in record[0]["notes"]])

    # "561$3a"):
    assert (
        "Family correspondence Originally collected by Henry Fitzhugh, willed to his wife Sarah Jackson Fitzhugh and given by her to her grandson Jonathan Irving Jackson, who collected some further information about his grandmother and the papers of their relatives and Cellarsville neighbors, the Arnold Fitzhugh's, before donating the materials along with his own papers as mayor of Cellarsville to the Historical Society"
        in notes
    )
    # "562"):
    assert (
        "The best get better Sue Hershkowitz 2 copies; Originally given orally as a keynote address"
        in notes
    )
    # "563"):
    assert "Gold-tooled morocco binding by Benjamin West, approximately 1840. [URI] Uk" in notes
    # "565"):
    # TODO: can't be right, spreadsheet shoduld include subfield 3 i think
    assert (
        "Military petitioners files 11; name; address; date of birth; place of birth; date of application; dates of service; branch of service; date of induction; rank; latest occupation; dependents; pensioners; Civil War (1861-1865) veterans"
        in notes
    )
    # "567"):
    assert "Continuous, deterministic, predictive" in notes


def test_should_add_notes_580_586_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='580' or @tag='583' or @tag='586']"
    record = default_map("test_notes_58x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert "Forms part of the Frances Benjamin Johnston Collection" in notes
    assert (
        "scrapbooks (10 volumes) 1 cu. ft. microfilm 198303 at completion of arrangement 1983 master film schedule Thomas Swing"
        in notes
    )

    assert "Tempest fantasy Pulitzer prize in music, 2004" in notes


def test_should_add_notes_590_599_to_notes_list(mapper):
    xpath = "//marc:datafield[@tag='590' or @tag='592' or @tag='599']"
    record = default_map("test_notes_59x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert "Labels reversed on library's copy" in notes


def test_should_parse_mode_of_issuance_correctly_2(mapper: BibsRulesMapper):
    xpath = "//marc:datafield[@tag='337' or @tag='338']"
    # "2-character code in 338"):
    record = default_map("test_carrier_and_format.xml", xpath, mapper)

    # print(json.dumps(record, sort_keys=True, indent=4))
    moi = record[0]["modeOfIssuanceId"]

    assert "9d18a02f-5897-4c31-9106-c9abb5c7ae8b" == moi

    # "337+338"):
    record = default_map("test_carrier_and_format.xml", xpath, mapper)
    formats = record[0]["instanceFormatIds"]

    assert "8d511d33-5e85-4c5d-9bce-6e3c9cd0c324" in formats

    # "2 338$b"):
    record = default_map("test_carrier_and_format.xml", xpath, mapper)
    formats = record[0]["instanceFormatIds"]

    assert 4 == len(formats)


def test_should_add_notes_550_556_to_notes_list_2(mapper):
    xpath = "//marc:datafield[@tag='550' or @tag='552' or @tag='555' or @tag='556']"

    record = default_map("test_notes_55x.xml", xpath, mapper)
    notes = [note["note"] for note in record[0]["notes"]]

    assert "Organ of the Potomac-side Naturalists' Club" in notes
    assert (
        "NYROADS The roads of New York, none NYROADS_TYPE The road types of New York, none 1 Interstate Highway, none 1-4 New York Road Types, none 1999010-19990201 unknown irregular"
        in notes
    )

    assert (
        "Finding aid Available in repository and on Internet; Folder level control; http://digital.library.pitt.edu/cgi-bin/f/findaid/findaid-idx?type=simple;c=ascead;view=text;subview=outline;didno=US-PPiU-ais196815"
        in notes
    )

    assert (
        "Disaster recovery : a model plan for libraries and information centers. 0959328971"
        in notes
    )

def test_simple_bib_map(mapper):
    instance = {}
    marc_record = pymarc.Record()
    marc_record.add_field(
        pymarc.Field(
            tag="245",
            indicators=["0", "0"],
            subfields=[
                pymarc.Subfield("a", "Modern Electrosynthetic Methods in Organic Chemistry /"),
                pymarc.Subfield("c", "Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."),
            ],
        )
    )
    marc_record.add_field(
        pymarc.Field(
            tag="100",
            indicators=["1", "0"],
            subfields=[
                pymarc.Subfield("a", "Christensen, Steen Hyldgaard"),
                pymarc.Subfield("e", "editor"),
            ],
        )
    )
    mapper.simple_bib_map(instance, marc_record, set(), ["legacy_id"])
    assert instance["title"] == "Modern Electrosynthetic Methods in Organic Chemistry / Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."
    assert instance["contributors"][0]["name"] == "Christensen, Steen Hyldgaard"
    assert instance["contributors"][0]["contributorNameTypeId"] == "2b94c631-fca9-4892-a730-03ee529ffe2a"
    assert instance["contributors"][0]["contributorTypeId"] == "9deb29d1-3e71-4951-9413-a80adac703d0"


def test_simple_bib_map_no_1xx(mapper):
    instance = {}
    marc_record = pymarc.Record()
    marc_record.add_field(
        pymarc.Field(
            tag="245",
            indicators=["0", "0"],
            subfields=[
                pymarc.Subfield("a", "Modern Electrosynthetic Methods in Organic Chemistry /"),
                pymarc.Subfield("c", "Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."),
            ],
        )
    )
    marc_record.add_field(
        pymarc.Field(
            tag="700",
            indicators=["1", "0"],
            subfields=[
                pymarc.Subfield("a", "Christensen, Steen Hyldgaard"),
                pymarc.Subfield("e", "editor"),
            ],
        )
    )
    mapper.simple_bib_map(instance, marc_record, set(), ["legacy_id"])
    assert instance["title"] == "Modern Electrosynthetic Methods in Organic Chemistry / Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."
    assert instance["contributors"][0]["name"] == "Christensen, Steen Hyldgaard"
    assert instance["contributors"][0]["contributorNameTypeId"] == "2b94c631-fca9-4892-a730-03ee529ffe2a"
    assert instance["contributors"][0]["contributorTypeId"] == "9deb29d1-3e71-4951-9413-a80adac703d0"


def test_simple_bib_map_too_many_1xx(mapper, caplog):
    instance = {}
    marc_record = pymarc.Record()
    marc_record.add_field(
        pymarc.Field(
            tag="245",
            indicators=["0", "0"],
            subfields=[
                pymarc.Subfield("a", "Modern Electrosynthetic Methods in Organic Chemistry /"),
                pymarc.Subfield("c", "Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."),
            ],
        )
    )
    marc_record.add_field(
        pymarc.Field(
            tag="100",
            indicators=["1", "0"],
            subfields=[
                pymarc.Subfield("a", "Christensen, Steen Hyldgaard"),
                pymarc.Subfield("e", "editor"),
            ],
        )
    )
    marc_record.add_field(
        pymarc.Field(
            tag="110",
            indicators=["1", "0"],
            subfields=[
                pymarc.Subfield("a", "Some Organization"),
                pymarc.Subfield("e", "publisher"),
            ],
        )
    )
    mapper.simple_bib_map(instance, marc_record, set(), ["legacy_id"])
    assert "Multiple main entry fields in record" in caplog.text
    assert instance["title"] == "Modern Electrosynthetic Methods in Organic Chemistry / Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."
    assert instance["contributors"][0]["name"] == "Christensen, Steen Hyldgaard"
    assert instance["contributors"][0]["contributorNameTypeId"] == "2b94c631-fca9-4892-a730-03ee529ffe2a"
    assert instance["contributors"][0]["contributorTypeId"] == "9deb29d1-3e71-4951-9413-a80adac703d0"


def test_simple_bib_map_no_1xx_7xx(mapper):
    instance = {}
    marc_record = pymarc.Record()
    marc_record.add_field(
        pymarc.Field(
            tag="245",
            indicators=["0", "0"],
            subfields=[
                pymarc.Subfield("a", "Modern Electrosynthetic Methods in Organic Chemistry /"),
                pymarc.Subfield("c", "Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."),
            ],
        )
    )
    mapper.simple_bib_map(instance, marc_record, set(), ["legacy_id"])
    assert instance["title"] == "Modern Electrosynthetic Methods in Organic Chemistry / Steen Hyldgaard Christensen, Christelle Didier, Andrew Jamison, Martin Meganck, Carl Mitcham, Byron Newberry, editors."
    assert "contributors" not in instance


def test_simple_bib_map_no_245(mapper):
    instance = {}
    marc_record = pymarc.Record()
    marc_record.add_field(
        pymarc.Field(
            tag="100",
            indicators=["1", "0"],
            subfields=[
                pymarc.Subfield("a", "Christensen, Steen Hyldgaard"),
                pymarc.Subfield("e", "editor"),
            ],
        )
    )
    with pytest.raises(TransformationRecordFailedError) as tfe:
        mapper.simple_bib_map(instance, marc_record, set(), ["legacy_id"])
    assert tfe.value.message == "No 245 field in MARC record"


def test_statistical_code_map_with_unmapped_codes_and_file_codes(mapper, caplog):
    mapper.task_configuration.statistical_code_mapping_fields = ["998$a$b$c", "003"]
    file_def = Mock(spec=FileDefinition)
    file_def.statistical_code = "withdrawn^-^withdrawn"
    record = pymarc.Record()
    record.add_field(
        pymarc.Field(
            tag="998",
            subfields=[
                pymarc.Subfield(code="a", value="arch^-^audstream"),
                pymarc.Subfield(code="b", value="ebooks"),
                pymarc.Subfield(code="c", value="compfiles^-^arch"),
                pymarc.Subfield(code="c", value="unmapped"),
            ],
        )
    )
    record.add_field(
        pymarc.Field(
            tag="003",
            data="FoD",
        )
    )
    folio_holdings = {}
    caplog.set_level(logging.DEBUG)
    mapper.map_statistical_codes(folio_holdings, file_def, record)
    assert len(folio_holdings["statisticalCodeIds"]) == 9
    assert "998_a:arch" in folio_holdings["statisticalCodeIds"]
    assert "998_a:audstream" in folio_holdings["statisticalCodeIds"]
    assert "998_b:ebooks" in folio_holdings["statisticalCodeIds"]
    assert "998_c:compfiles" in folio_holdings["statisticalCodeIds"]
    assert "003:FoD" in folio_holdings["statisticalCodeIds"]
    assert "998_c:unmapped" in folio_holdings["statisticalCodeIds"]
    assert "withdrawn" in folio_holdings["statisticalCodeIds"]
    mapper.map_statistical_code_ids("1", folio_holdings)
    assert len(folio_holdings["statisticalCodeIds"]) == 6
    assert "b6b46869-f3c1-4370-b603-29774a1e42b1" in folio_holdings["statisticalCodeIds"]
    assert "e10796e0-a594-47b7-b748-3a81b69b3d9b" in folio_holdings["statisticalCodeIds"]
    assert "9d8abbe2-1a94-4866-8731-4d12ac09f7a8" in folio_holdings["statisticalCodeIds"]
    assert "bb76b1c1-c9df-445c-8deb-68bb3580edc2" in folio_holdings["statisticalCodeIds"]
    assert "6d584d0e-3dbc-46c4-a1bd-e9238dd9a6be" in folio_holdings["statisticalCodeIds"]
    assert "c4073462-6144-4b69-a543-dd131e241799" in folio_holdings["statisticalCodeIds"]
    assert "Statistical code '998_c:unmapped' not found in FOLIO" in "".join(caplog.messages)


def _record_with(fields):
    record = pymarc.Record()
    for field in fields:
        record.add_field(field)
    return record


def _field(tag, *subfields):
    return pymarc.Field(
        tag=tag,
        indicators=[" ", " "],
        subfields=[pymarc.Subfield(code=c, value=v) for c, v in subfields],
    )


def test_get_bib_id_from_990a_keeps_source_order_with_001_last():
    record = _record_with(
        [
            pymarc.Field(tag="001", data="zzz-001"),
            _field("990", ("a", "b-990")),
            _field("990", ("a", "a-990")),
        ]
    )
    assert BibsRulesMapper.get_bib_id_from_990a(record, "x") == ["b-990", "a-990", "zzz-001"]


def test_get_bib_id_from_990a_removes_duplicates_keeping_first():
    record = _record_with(
        [
            pymarc.Field(tag="001", data="b-990"),
            _field("990", ("a", " b-990 ")),
            _field("990", ("a", "a-990")),
            _field("990", ("a", "b-990")),
        ]
    )
    assert BibsRulesMapper.get_bib_id_from_990a(record, "x") == ["b-990", "a-990"]


def test_get_bib_id_from_990a_fails_without_ids():
    record = _record_with([pymarc.Field(tag="001", data="  ")])
    with pytest.raises(TransformationRecordFailedError):
        BibsRulesMapper.get_bib_id_from_990a(record, "x")


def test_get_bib_id_from_907y_keeps_subfield_order():
    record = _record_with([_field("907", ("y", "y-id"), ("a", "a-id"))])
    assert BibsRulesMapper.get_bib_id_from_907y(record, "x") == ["y-id", "a-id"]
    record = _record_with([_field("907", ("a", "a-id"), ("y", "y-id"))])
    assert BibsRulesMapper.get_bib_id_from_907y(record, "x") == ["a-id", "y-id"]


def test_get_bib_id_from_907y_removes_duplicates_keeping_first():
    record = _record_with([_field("907", ("a", "b"), ("y", "a"), ("a", "b"), ("y", "c"))])
    assert BibsRulesMapper.get_bib_id_from_907y(record, "x") == ["b", "a", "c"]


def test_bib_ids_do_not_depend_on_hash_seed():
    import os
    import subprocess
    import sys

    code = (
        "import pymarc\n"
        "from folio_migration_tools.marc_rules_transformation.rules_mapper_bibs import "
        "BibsRulesMapper as M\n"
        "r = pymarc.Record()\n"
        "r.add_field(pymarc.Field(tag='001', data='id-001'))\n"
        "for v in ['id-b', 'id-a', 'id-d', 'id-c', 'id-e']:\n"
        "    r.add_field(pymarc.Field(tag='990', indicators=[' ', ' '],"
        " subfields=[pymarc.Subfield(code='a', value=v)]))\n"
        "print(M.get_bib_id_from_990a(r, 'x'))\n"
    )
    outputs = set()
    for seed in ("1", "2", "3", "4"):
        env = {**os.environ, "PYTHONHASHSEED": seed}
        result = subprocess.run(
            [sys.executable, "-c", code], env=env, capture_output=True, text=True, check=True
        )
        outputs.add(result.stdout)
    assert outputs == {"['id-b', 'id-a', 'id-d', 'id-c', 'id-e', 'id-001']\n"}


def test_get_valid_folio_record_ids_keeps_legacy_id_order():
    ids = MarcFileProcessor.get_valid_folio_record_ids(
        ["z", "m", "a", "m", "q"], {"q"}, MigrationReport()
    )
    assert ids == ["z", "m", "a"]


def test_instance_format_ids_keep_first_seen_order(mapper):
    mapper.get_instance_format_ids = Mock(return_value=["f3", "f1", "f3", "f2", "f1"])
    record = default_map("test1.xml", xpath_245, mapper)
    assert record[0]["instanceFormatIds"] == ["f3", "f1", "f2"]


def _instance_uuid(mapper, legacy_id):
    return str(FolioUUID(mapper.base_string_for_folio_uuid, FOLIONamespaces.instances, legacy_id))


def test_instance_uuid_comes_from_first_legacy_id(mapper):
    folio_instance = mapper.perform_initial_preparation(
        FileDefinition(file_name="x.mrc", create_source_records=False),
        pymarc.Record(),
        ["first", "second", "third"],
    )
    assert folio_instance["id"] == _instance_uuid(mapper, "first")
    assert folio_instance["id"] != _instance_uuid(mapper, "third")


def test_aleph_instance_uuid_comes_from_first_998b(mapper):
    mapper.task_configuration.ils_flavour = IlsFlavour.aleph
    record = _record_with(
        [
            pymarc.Field(tag="001", data="id-001"),
            _field("998", ("b", "first-998")),
            _field("998", ("b", "second-998")),
        ]
    )
    legacy_ids = mapper.get_legacy_ids(record, 1)
    assert legacy_ids == ["first-998", "second-998"]
    folio_instance = mapper.perform_initial_preparation(
        FileDefinition(file_name="x.mrc", create_source_records=False), record, legacy_ids
    )
    assert folio_instance["id"] == _instance_uuid(mapper, "first-998")


def test_tagf990a_instance_uuid_uses_990a_or_001(mapper):
    mapper.task_configuration.ils_flavour = IlsFlavour.tagf990a
    file_def = FileDefinition(file_name="x.mrc", create_source_records=False)
    with_990 = _record_with(
        [
            pymarc.Field(tag="001", data="id-001"),
            _field("990", ("a", "b-990")),
            _field("990", ("a", "a-990")),
        ]
    )
    ids = mapper.get_legacy_ids(with_990, 1)
    assert mapper.perform_initial_preparation(file_def, with_990, ids)[
        "id"
    ] == _instance_uuid(mapper, "b-990")
    without_990 = _record_with([pymarc.Field(tag="001", data="id-001")])
    ids = mapper.get_legacy_ids(without_990, 1)
    assert mapper.perform_initial_preparation(file_def, without_990, ids)[
        "id"
    ] == _instance_uuid(mapper, "id-001")


def test_tag907y_instance_uuid_comes_from_first_subfield(mapper):
    mapper.task_configuration.ils_flavour = IlsFlavour.tag907y
    record = _record_with([_field("907", ("y", "y-id"), ("a", "a-id"))])
    ids = mapper.get_legacy_ids(record, 1)
    folio_instance = mapper.perform_initial_preparation(
        FileDefinition(file_name="x.mrc", create_source_records=False), record, ids
    )
    assert folio_instance["id"] == _instance_uuid(mapper, "y-id")


def test_srs_id_is_built_from_first_legacy_id(mapper):
    record = _record_with([pymarc.Field(tag="001", data="id-001")])
    out = io.StringIO()
    mapper.save_source_record(
        out,
        FOLIONamespaces.instances,
        mapper.folio_client,
        record,
        {"id": _instance_uuid(mapper, "first")},
        ["first", "second"],
        False,
    )
    expected = str(
        FolioUUID(
            mapper.base_string_for_folio_uuid, FOLIONamespaces.srs_records_bib, "first"
        )
    )
    not_expected = str(
        FolioUUID(
            mapper.base_string_for_folio_uuid, FOLIONamespaces.srs_records_bib, "second"
        )
    )
    assert expected in out.getvalue()
    assert not_expected not in out.getvalue()
