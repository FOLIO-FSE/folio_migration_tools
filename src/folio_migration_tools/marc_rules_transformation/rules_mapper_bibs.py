"""MARC21 to FOLIO Instance mapper using community specifications."""

from __future__ import annotations

import logging
import re
import sys
import time
import typing
import uuid
from pathlib import Path
from typing import TYPE_CHECKING, Dict, Generator, List

from defusedxml.ElementTree import fromstring
from folio_uuid.folio_namespaces import FOLIONamespaces
from folio_uuid.folio_uuid import FolioUUID
from folioclient import FolioClient
from pymarc.field import Field
from pymarc.record import Leader, Record

from folio_migration_tools.report_store import iter_fields, marc_location
from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    HridHandling,
    IlsFlavour,
    LibraryConfiguration,
)
from folio_migration_tools.marc_rules_transformation.conditions import Conditions
from folio_migration_tools.marc_rules_transformation.rules_mapper_base import (
    RulesMapperBase,
)
from folio_migration_tools.migration_tasks.migration_task_base import MarcTaskConfigurationBase

if TYPE_CHECKING:
    from folio_migration_tools.migration_tasks.bibs_transformer import BibsTransformer

logger = logging.getLogger(__name__)

MAIN_ENTRY_TAGS = ("100", "110", "111", "130")
ADDED_ENTRY_TAGS = ("700", "710", "711", "730")
# The tags simple_bib_map maps when Data Import loads the MARC records
DATA_IMPORT_MAPPED_TAGS = {*MAIN_ENTRY_TAGS, *ADDED_ENTRY_TAGS, "245"}


class BibsRulesMapper(RulesMapperBase):
    """Map MARC records to FOLIO inventory instance format."""

    task_configuration: BibsTransformer.TaskConfiguration
    conditions: Conditions

    def __init__(
        self,
        folio_client: FolioClient,
        library_configuration: LibraryConfiguration,
        task_configuration: MarcTaskConfigurationBase,
        statistical_codes_map: Dict[str, str] | None = None,
    ):
        """Initialize mapper for bibliographic record transformations.

        Args:
            folio_client (FolioClient): FOLIO API client.
            library_configuration (LibraryConfiguration): Library configuration.
            task_configuration (MarcTaskConfigurationBase): Bibs transformation configuration.
            statistical_codes_map (Dict[str, str]): Mapping for statistical codes.
        """
        super().__init__(
            folio_client,
            library_configuration,
            task_configuration,
            statistical_codes_map,
            self.get_instance_schema(folio_client),
            Conditions(folio_client, self, "bibs", library_configuration.folio_release),
        )
        logger.info("Fetching mapping rules from the tenant")
        rules_endpoint = "/mapping-rules/marc-bib"
        self.mappings = self.folio_client.folio_get_single_object(rules_endpoint) or {}
        self.conditions.validate_mapping_rules(
            self.mappings,
            (
                DATA_IMPORT_MAPPED_TAGS
                if getattr(self.task_configuration, "data_import_marc", False)
                else None
            ),
        )
        logger.info("Fetching valid language codes...")
        self.language_codes = list(self.fetch_language_codes())
        self.bib_relationship_records: list = []
        self.other_mode_of_issuance_id = get_unspecified_mode_of_issuance(self.folio_client)
        if getattr(self.task_configuration, "data_import_marc", False):
            self.hrid_handler.deactivate035_from001 = True
        self.start = time.time()

    def perform_initial_preparation(
        self, file_def: FileDefinition, marc_record: Record, legacy_ids: List[str]
    ):
        folio_instance = {}
        folio_instance["id"] = str(
            FolioUUID(
                self.base_string_for_folio_uuid,
                FOLIONamespaces.instances,
                legacy_ids[0],
            )
        )
        if (
            all([self.create_source_records, file_def.create_source_records])
            or self.hrid_handler.handling == HridHandling.preserve001
        ):
            self.hrid_handler.handle_hrid(
                FOLIONamespaces.instances,
                folio_instance,
                marc_record,
                legacy_ids,
            )
        self.handle_leader_05(marc_record, legacy_ids)
        if getattr(self.task_configuration, "add_administrative_notes_with_legacy_ids", False):
            for legacy_id in legacy_ids:
                self.add_legacy_id_to_admin_note(folio_instance, legacy_id)

        return folio_instance

    def handle_leader_05(self, marc_record: Record, legacy_ids: List[str]):
        leader_05 = marc_record.leader[5] or "Empty"
        self.migration_report.add("RecordStatus", i18n_t("Original value") + f": {leader_05}")
        if leader_05 not in ["a", "c", "d", "n", "p"]:
            marc_record.leader = Leader(f"{marc_record.leader[:5]}c{marc_record.leader[6:]}")
            self.migration_report.add(
                "RecordStatus", i18n_t("Changed %{a} to %{b}", a=leader_05, b="c")
            )
        if leader_05 == "d":
            Helper.log_issue(
                "BIB-LEADER-DELETED",
                legacy_ids,
                marc_record.leader,
                marc_location("LDR", span=5),
            )

    def parse_record(
        self, marc_record: Record, file_def: FileDefinition, legacy_ids: List[str]
    ) -> list[dict]:
        """Parse a MARC bib record into a FOLIO Inventory instance object.

        Community mapping suggestion: https://bit.ly/2S7Gyp3

        Args:
            marc_record (Record): _description_
            file_def (FileDefinition): _description_
            legacy_ids (List[str]): List of legacy ids in record

        Returns:
            dict: _description_
        """
        self.print_progress()
        ignored_subsequent_fields: set = set()
        bad_tags = set(getattr(self.task_configuration, "tags_to_delete", []))  # "907"
        folio_instance = self.perform_initial_preparation(file_def, marc_record, legacy_ids)
        if getattr(self.task_configuration, "data_import_marc", False):
            self.simple_bib_map(folio_instance, marc_record, ignored_subsequent_fields, legacy_ids)
        else:
            for marc_field in iter_fields(marc_record):
                self.report_marc_stats(marc_field, bad_tags, legacy_ids, ignored_subsequent_fields)
                if marc_field.tag not in ignored_subsequent_fields:
                    self.process_marc_field(
                        folio_instance,
                        marc_field,
                        ignored_subsequent_fields,
                        legacy_ids,
                    )

        self.perform_additional_parsing(folio_instance, marc_record, legacy_ids, file_def)
        clean_folio_instance = self.validate_required_properties(
            "-".join(legacy_ids), folio_instance, self.schema, FOLIONamespaces.instances
        )
        self.dedupe_rec(clean_folio_instance)
        marc_record.remove_fields(*list(bad_tags))
        self.report_folio_mapping(clean_folio_instance, self.schema)
        return [clean_folio_instance]

    def simple_bib_map(
        self,
        folio_instance: dict,
        marc_record: Record,
        ignored_subsequent_fields: set,
        legacy_ids: List[str],
    ):
        """Apply simplified MARC-to-instance mapping for Data Import flow.

        Creates a minimal FOLIO Instance record to be used with a Data Import
        based MARC loading flow, rather than creating SRS records during transformation.

        Args:
            folio_instance (dict): The FOLIO instance record to populate.
            marc_record (Record): The source MARC record.
            ignored_subsequent_fields (set): Fields to skip during processing.
            legacy_ids (List[str]): Legacy identifiers for the record.
        """
        main_entry_field_tags = list(MAIN_ENTRY_TAGS)
        main_entry_fields = marc_record.get_fields(*main_entry_field_tags)
        main_entry_fields.sort(key=lambda x: int(x.tag))
        if len(main_entry_fields) > 1:
            Helper.log_issue(
                "BIB-MAIN-ENTRY-MULTIPLE",
                legacy_ids,
                [str(field) for field in main_entry_fields],
                marc_location(main_entry_fields[1].tag),
            )
        if not main_entry_fields:
            main_entry_fields += marc_record.get_fields(*ADDED_ENTRY_TAGS)
            main_entry_fields.sort(key=lambda x: int(x.tag))
        if main_entry_fields:
            self.process_marc_field(
                folio_instance, main_entry_fields[0], ignored_subsequent_fields, legacy_ids
            )
        try:
            self.process_marc_field(
                folio_instance, marc_record["245"], ignored_subsequent_fields, legacy_ids
            )
        except KeyError as ke:
            raise TransformationRecordFailedError(legacy_ids, code="BIB-NO-245") from ke

    def perform_additional_parsing(
        self,
        folio_instance: dict,
        marc_record: Record,
        legacy_ids: List[str],
        file_def: FileDefinition,
    ) -> None:
        """Do stuff not easily captured by the mapping rules.

        Args:
            folio_instance (dict): _description_
            marc_record (Record): _description_
            legacy_ids (List[str]): _description_
            file_def (FileDefinition): _description_
        """
        if file_def.create_source_records and self.create_source_records:
            folio_instance["source"] = "MARC"
        else:
            folio_instance["source"] = "FOLIO"
        folio_instance["instanceFormatIds"] = list(
            dict.fromkeys(self.get_instance_format_ids(marc_record, legacy_ids))
        )
        folio_instance["instanceTypeId"] = self.get_instance_type_id(marc_record, legacy_ids)

        folio_instance["modeOfIssuanceId"] = self.get_mode_of_issuance_id(marc_record, legacy_ids)
        self.handle_languages(folio_instance, marc_record, legacy_ids)
        self.handle_suppression(folio_instance, file_def)
        # Map statistical codes from MARC and FileDefinition, then map the IDs
        self.map_statistical_codes(folio_instance, file_def, marc_record)
        self.map_statistical_code_ids(legacy_ids, folio_instance)
        self.handle_holdings(marc_record)
        if prec_titles := folio_instance.get("precedingTitles", []):
            self.migration_report.add("PrecedingSuccedingTitles", f"{len(prec_titles)}")
            del folio_instance["precedingTitles"]
        if succ_titles := folio_instance.get("succeedingTitles", []):
            del folio_instance["succeedingTitles"]
            self.migration_report.add("PrecedingSuccedingTitles", f"{len(succ_titles)}")
        if getattr(self.task_configuration, "capture_bib_level_relationships", True):
            self.extract_bib_relationship_fields(marc_record, legacy_ids, folio_instance)

    def handle_languages(self, folio_instance: Dict, marc_record: Record, legacy_ids: List[str]):
        if "languages" in folio_instance:
            orig_languages = dict.fromkeys(folio_instance["languages"])
            orig_languages.update(dict.fromkeys(self.get_languages(marc_record, legacy_ids)))
            folio_instance["languages"] = list(orig_languages.keys())
        else:
            folio_instance["languages"] = self.get_languages(marc_record, legacy_ids)
        folio_instance["languages"] = list(
            self.filter_langs(folio_instance["languages"], marc_record, legacy_ids)
        )

    def get_instance_schema(self, folio_client: FolioClient):
        logger.info("Fetching Instance schema...")
        return folio_client.get_instance_json_schema()

    def handle_holdings(self, marc_record: Record):
        if "852" in marc_record:
            holdingsfields = marc_record.get_fields(
                "852", "866", "867", "868", "865", "864", "863"
            )
            f852s = (f for f in holdingsfields if f.tag == "852")
            f86xs = (
                f for f in holdingsfields if f.tag in ["866", "867", "868", "865", "864", "863"]
            )
            if f852s and not f86xs:
                self.migration_report.add(
                    "HoldingsGenerationFromBibs",
                    i18n_t(
                        "Records with %{has_many}s but no %{has_no}", has_many="852", has_no="86X"
                    ),
                )
            elif any(f852s):
                self.migration_report.add(
                    "HoldingsGenerationFromBibs",
                    i18n_t(
                        "Records with both %{has_many}s and at least one %{has_one}",
                        has_one="86X",
                        has_many="852",
                    ),
                )

            elif any(f86xs):
                self.migration_report.add(
                    "HoldingsGenerationFromBibs",
                    i18n_t("Records without %{has_no}s but with %{has}", has="86X", has_no="852"),
                )

    def extract_bib_relationship_fields(
        self, marc_record: Record, legacy_ids: List[str], folio_instance: dict
    ) -> None:
        """Capture raw 773/774 bib-level relationship data for later analysis.

        The related record's FOLIO instance may not exist yet (or ever, e.g. for
        $w values that are OCLC numbers rather than IDs we maintain a map for), so
        this only records what is present in the field rather than attempting to
        resolve it. The captured data is meant to support a later, separate task
        that builds FOLIO instance relationships.

        Args:
            marc_record (Record): The source MARC record.
            legacy_ids (List[str]): Legacy identifiers for the record.
            folio_instance (dict): The (in-progress) FOLIO instance record.
        """
        relationship_fields = marc_record.get_fields("773", "774")
        if not relationship_fields:
            return
        self.migration_report.add(
            "BibLevelRelationships773774", i18n_t("Records with at least one 773 or 774 field")
        )
        for field in relationship_fields:
            direction = (
                "773 - this record links up to a host record"
                if field.tag == "773"
                else "774 - this record links down to a constituent record"
            )
            self.migration_report.add(
                "BibLevelRelationships773774", i18n_t("%{tag} field found", tag=field.tag)
            )
            w_values = field.get_subfields("w")
            if not w_values:
                self.migration_report.add(
                    "BibLevelRelationships773774",
                    i18n_t("%{tag} field missing $w", tag=field.tag),
                )
            for w_value in w_values:
                match = re.match(r"^\((?P<prefix>[^)]+)\)", w_value)
                prefix = match.group("prefix") if match else i18n_t("no parenthetical prefix")
                self.migration_report.add(
                    "BibLevelRelationships773774",
                    i18n_t("%{tag} $w identifier prefix", tag=field.tag) + f": {prefix}",
                )
            self.bib_relationship_records.append(
                {
                    # hrid is often unset here (only assigned for source-records/SRS
                    # or preserve001 handling); instance_id is always present and is
                    # the reliable correlation key. legacy_ids[0] is the id the instance
                    # UUID is built from.
                    "instance_id": folio_instance.get("id"),
                    "hrid": folio_instance.get("hrid"),
                    "legacy_id": legacy_ids[0],
                    "marc_tag": field.tag,
                    "direction": direction,
                    "indicator1": field.indicator1,
                    "indicator2": field.indicator2,
                    "subfields": [
                        {"code": subfield.code, "value": subfield.value}
                        for subfield in field.subfields
                    ],
                }
            )

    def wrap_up(self):
        logger.info("Mapper wrapping up")
        if self.create_source_records:
            if getattr(self.task_configuration, "update_hrid_settings", False):
                self.hrid_handler.store_hrid_settings()

    def get_instance_type_id(self, marc_record: Record, legacy_ids: List[str]) -> str:
        return_id = ""

        def get_folio_id_by_name(f336a: str):
            match_template = f336a.lower().replace(" ", "")
            match = next(
                (
                    f["id"]
                    for f in self.folio_client.instance_types
                    if f["name"].lower().replace(" ", "") == match_template
                ),
                "",
            )
            if match:
                self.migration_report.add(
                    "RecourceTypeMapping",
                    "336$a - "
                    + i18n_t("Successful matching on %{criteria}", criteria=match_template)
                    + f" ({f336a})",
                )
            else:
                self.migration_report.add(
                    "RecourceTypeMapping",
                    "336$a - "
                    + i18n_t("Unsuccessful matching on %{criteria}", criteria=match_template)
                    + f" ({f336a})",
                )
                Helper.log_issue(
                    "BIB-TYPE-336A-UNMATCHED",
                    legacy_ids,
                    f336a,
                    marc_location("336", "a"),
                )
            return match

        if not self.folio_client.instance_types:
            raise TransformationProcessError("", "No instance_types setup in tenant")

        if "336" in marc_record and "b" not in marc_record["336"]:
            self.migration_report.add("RecourceTypeMapping", i18n_t("Subfield b not in 336"))
            if "a" in marc_record["336"]:
                return_id = get_folio_id_by_name(marc_record["336"]["a"])

        if "336" in marc_record and "b" in marc_record["336"]:
            f336_b = marc_record["336"]["b"].lower().replace(" ", "")
            f336_b_norm = f336_b.lower().replace(" ", "")
            t = self.conditions.get_ref_data_tuple_by_code(
                self.folio_client.instance_types,
                "instance_types",
                f336_b_norm,
            )
            if not t:
                self.migration_report.add(
                    "RecourceTypeMapping",
                    "336$b - "
                    + i18n_t(
                        "Code %{code} ('%{code_raw}') not found in FOLIO ",
                        code=f336_b_norm,
                        code_raw=f336_b,
                    ),
                )
                Helper.log_issue(
                    "BIB-TYPE-336B-NOT-FOUND",
                    legacy_ids,
                    f336_b,
                    marc_location("336", "b"),
                )
            else:
                self.migration_report.add(
                    "RecourceTypeMapping",
                    "336$b "
                    + i18n_t(
                        "%{fro} mapped from %{record}", fro=t[1], record=marc_record["336"]["b"]
                    ),
                )
                return_id = t[0]

        if not return_id:
            t = self.conditions.get_ref_data_tuple_by_code(
                self.folio_client.instance_types, "instance_types", "zzz"
            )
            return_id = t[0]
        return return_id

    def get_instance_format_id_by_code(self, legacy_ids: List[str], code: str):
        try:
            match = next(f for f in self.folio_client.instance_formats if f["code"] == code)
            self.migration_report.add(
                "InstanceFormat",
                i18n_t("Successful match") + f"  - {code}->{match['name']}",
            )
            return match["id"]
        except Exception:
            # TODO: Distinguish between generated codes and proper 338bs
            Helper.log_issue(
                "BIB-FORMAT-CODE-NOT-FOUND",
                legacy_ids,
                code,
                marc_location("338", "b"),
            )
            self.migration_report.add(
                "InstanceFormat",
                i18n_t("Code '%{code}' not found in FOLIO", code=code),
            )
            return ""

    def get_instance_format_id_by_name(self, f337a: str, f338a: str, legacy_ids: List[str]):
        f337a = f337a.lower().strip()
        f338a = f338a.lower().strip()
        match_template = f"{f337a} -- {f338a}"
        try:
            match = next(
                f
                for f in self.folio_client.instance_formats
                if f["name"].lower() == match_template
            )
            self.migration_report.add(
                "InstanceFormat",
                i18n_t(
                    "Successful matching on %{criteria_1} and %{criteria_2}",
                    criteria_1="337$a",
                    criteria_2="338$a",
                )
                + f" - {match_template}->{match['name']}",
            )
            return match["id"]
        except Exception:
            Helper.log_issue(
                "BIB-FORMAT-337A-338A-UNMATCHED",
                legacy_ids,
                match_template,
                marc_location("338", "a"),
            )
            self.migration_report.add(
                "InstanceFormat",
                i18n_t(
                    "Unsuccessful matching on %{criteria_1} and %{criteria_2}",
                    criteria_1="337$a",
                    criteria_2="338$a",
                )
                + f" - {match_template}",
            )
            return ""

    def f338_source_is_rda_carrier(self, field: Field):
        if "2" not in field:
            self.migration_report.add(
                "InstanceFormat",
                i18n_t("Instance Format not mapped from field since 338$2 is missing"),
            )
            return False
        elif field["2"].strip().startswith("rdacarrier"):
            return True
        self.migration_report.add(
            "InstanceFormat",
            i18n_t(
                "InstanceFormat not mapped since 338$2 (Source) is set to %{source}",
                source=field["2"],
            ),
        )
        return False

    def get_instance_format_ids_from_a(
        self, field_index: int, f_338: Field, all_337s: List[Field], legacy_id: List[str]
    ):
        self.migration_report.add(
            "InstanceFormat",
            i18n_t("338$b is missing. Will try parse from 337$a and 338$a"),
        )
        for a in f_338.get_subfields("a"):
            corresponding_337 = all_337s[field_index] if field_index < len(all_337s) else None
            if corresponding_337 and "a" in corresponding_337:
                if fmt_id := self.get_instance_format_id_by_name(
                    corresponding_337["a"], a, legacy_id
                ):
                    yield fmt_id

    def get_instance_format_ids(self, marc_record: Record, legacy_id: List[str]):
        all_337s = marc_record.get_fields("337")
        all_338s = marc_record.get_fields("338")
        for fidx, f_338 in enumerate(all_338s):
            if self.f338_source_is_rda_carrier(f_338):
                if "b" not in f_338 and "a" in f_338:
                    yield from self.get_instance_format_ids_from_a(
                        fidx, f_338, all_337s, legacy_id
                    )

                for sfidx, b in enumerate(f_338.get_subfields("b")):
                    b = b.replace(" ", "")
                    if len(b) == 2:
                        # Normal 338b. should be able to map this
                        yield self.get_instance_format_id_by_code(legacy_id, b)
                    elif len(b) == 1:
                        corresponding_337 = all_337s[fidx] if fidx < len(all_337s) else None
                        if not corresponding_337:
                            # No matching 337. No use mapping the 338
                            s = i18n_t(
                                "No corresponding 337 to 338 even though 338$b was one character"
                            )
                            Helper.log_issue(
                                "BIB-FORMAT-NO-337", legacy_id, b, marc_location("338", "b", fidx)
                            )
                            self.migration_report.add(
                                "InstanceFormat",
                                s,
                            )
                        else:
                            # Corresponding 337. Try to combine the codes.
                            corresponding_b = (
                                corresponding_337.get_subfields("b")[sfidx]
                                if sfidx < len(corresponding_337.get_subfields("b"))
                                else None
                            )
                            if not corresponding_b:
                                s = i18n_t("No corresponding $b in corresponding 338")
                                Helper.log_issue(
                                    "BIB-FORMAT-NO-CORRESPONDING-B",
                                    legacy_id,
                                    "",
                                    marc_location("338", "b", fidx),
                                )
                                self.migration_report.add("InstanceFormat", s)
                            else:
                                combined_code = (corresponding_b + b).strip()
                                if len(combined_code) == 2:
                                    yield self.get_instance_format_id_by_code(
                                        legacy_id, combined_code
                                    )

    def get_mode_of_issuance_id(self, marc_record: Record, legacy_ids: List[str]) -> str:
        level = marc_record.leader[7]
        try:
            name = "unspecified"
            if level in ["a", "c", "d", "m"]:
                name = "single unit"
            if level in ["b", "s"]:
                name = "serial"
            if level == "i":
                name = "integrating resource"
            ret = next(
                (
                    i["id"]
                    for i in self.folio_client.modes_of_issuance
                    if name.lower() == i["name"].lower()
                ),
                "",
            )

            self.migration_report.add("MatchedModesOfIssuanceCode", f"{name} -- {ret}")

            if not ret:
                self.migration_report.add(
                    "MatchedModesOfIssuanceCode", i18n_t("Unmatched level") + f": {level}"
                )

                return self.other_mode_of_issuance_id
            return ret
        except IndexError:
            self.migration_report.add(
                "PossibleCleaningTasks", i18n_t("No Leader[7] in") + f" {legacy_ids}"
            )

            return self.other_mode_of_issuance_id
        except StopIteration as ee:
            logger.exception(f"{marc_record.leader} {list(self.folio_client.modes_of_issuance)}")
            raise ee from ee

    def get_nature_of_content(self, marc_record: Record) -> List[str]:
        return ["81a3a0e2-b8e5-4a7a-875d-343035b4e4d7"]

    def get_languages_008(self, marc_record: Record):
        f008_field = marc_record["008"]
        if f008_field and f008_field.data and len(f008_field.data) > 38:
            return "".join(f008_field.data[35:38])
        return ""

    def get_languages_041(self, marc_record: Record, legacy_id: List[str]) -> Dict[str, None]:
        languages = {}
        lang_fields = marc_record.get_fields("041")
        if not any(lang_fields):
            return {}
        subfields = "abdefghjkmn"
        for lang_idx, lang_tag in enumerate(lang_fields):
            if "2" in lang_tag:
                self.migration_report.add("LanguageCodeSources", lang_tag["2"])
                Helper.log_issue(
                    "BIB-LANG-OTHER-SOURCE",
                    legacy_id,
                    lang_tag.value(),
                    marc_location("041", "2", lang_idx),
                )
            lang_codes = lang_tag.get_subfields(*list(subfields))
            for lang_code in lang_codes:
                lang_code = lang_code.lower().replace(" ", "")
                langlength = len(lang_code)
                if langlength == 3:
                    languages[lang_code.replace(" ", "")] = None
                elif langlength > 3 and langlength % 3 == 0:
                    lc = lang_code.replace(" ", "")
                    new_codes = {lc[i : i + 3]: None for i in range(0, len(lc), 3)}
                    languages.update(new_codes)
        languages = {
            str(lang): None
            for lang in self.filter_langs(
                list(filter(None, languages.keys())), marc_record, legacy_id
            )
            if lang
        }
        return languages

    def get_languages(self, marc_record: Record, legacy_id: List[str]) -> List[str]:
        """Get languages and tranforms them to correct codes.

        Args:
            marc_record (Record): A pymarc Record object
            legacy_id (List[str]): A list of legacy ids from the legacy record

        Returns:
            List[str]: List of language codes
        """
        languages = self.get_languages_041(marc_record, legacy_id)
        languages[self.get_languages_008(marc_record)] = None
        for lang in languages:
            self.migration_report.add("LanguagesInRecords", lang)
        return list(languages)

    def fetch_language_codes(self) -> Generator[str, None, None]:
        """Loads the  list of standardized language codes from LoC.

        Yields:
            Generator[str, None, None]: _description_
        """
        path = Path(__file__).parent / "loc_language_codes.xml"
        with open(path) as f:
            lines = "".join(f.readlines())
        tree = fromstring(lines)
        name_space = "{info:lc/xmlns/codelist-v1}"
        xpath_expr = "{0}languages/{0}language/{0}code".format(name_space)
        for code in tree.findall(xpath_expr):
            if code.text is not None:
                yield code.text

    def filter_langs(
        self, language_values: List[str], marc_record: Record, index_or_legacy_id: List[str]
    ) -> typing.Generator:
        forbidden_values = ["###", "zxx", "n/a", "N/A", "|||"]
        for language_value in language_values:
            if language_value in self.language_codes and language_value not in forbidden_values:
                yield language_value
            elif language_value == "jap":
                yield "jpn"
            elif language_value == "fra":
                yield "fre"
            elif language_value == "sve":
                yield "swe"
            elif language_value == "tys":
                yield "ger"
            elif not language_value:
                continue
            elif not language_value.strip():
                continue
            elif language_value not in forbidden_values:
                Helper.log_issue("BIB-LANG-UNRECOGNIZED", index_or_legacy_id, language_value)
                self.migration_report.add(
                    "UnrecognizedLanguageCodes",
                    i18n_t("Unrecognized language codes in record") + f": {language_value}",
                )

    def get_legacy_ids(self, marc_record: Record, idx: int) -> List[str]:
        ils_flavour: IlsFlavour = self.task_configuration.ils_flavour
        if ils_flavour in {IlsFlavour.sierra, IlsFlavour.millennium}:
            return get_iii_bib_id(marc_record)
        elif ils_flavour == IlsFlavour.tag907y:
            return RulesMapperBase.get_bib_id_from_907y(marc_record, idx)
        elif ils_flavour == IlsFlavour.tagf990a:
            return RulesMapperBase.get_bib_id_from_990a(marc_record, idx)
        elif ils_flavour == IlsFlavour.aleph:
            return self.get_aleph_bib_id(marc_record)
        elif ils_flavour in {IlsFlavour.voyager, "voyager", IlsFlavour.tag001}:
            return RulesMapperBase.get_bib_id_from_001(marc_record, idx)
        elif ils_flavour == IlsFlavour.koha:
            try:
                return [marc_record["999"]["c"]]
            except Exception as e:
                raise TransformationRecordFailedError(
                    idx,
                    data_value=marc_record.as_json(),
                    code="BIB-999C-MISSING",
                ) from e
        elif ils_flavour == IlsFlavour.custom:
            return get_custom_bib_id(marc_record, self.task_configuration.custom_bib_id_field)
        elif ils_flavour == IlsFlavour.none:
            return [str(uuid.uuid4())]
        else:
            raise TransformationProcessError("", f"ILS {ils_flavour} not configured")

    def get_aleph_bib_id(self, marc_record: Record) -> List[str]:
        res = {f["b"].strip(): None for f in marc_record.get_fields("998") if "b" in f}
        if any(res):
            self.migration_report.add_general_statistics(
                i18n_t("legacy id from %{fro}", fro="998$b")
            )
            return list(res)
        else:
            try:
                ret = [marc_record["001"].format_field().strip()]
                self.migration_report.add_general_statistics(
                    i18n_t("legacy id from %{fro}", fro="001")
                )
                return ret
            except Exception as e:
                raise TransformationRecordFailedError(
                    "unknown identifier",
                    data_value=marc_record.as_json(),
                    code="BIB-ALEPH-ID-MISSING",
                ) from e


def get_unspecified_mode_of_issuance(folio_client: FolioClient) -> str:
    m_o_is = list(folio_client.modes_of_issuance)
    if not any(m_o_is):
        logger.critical("No Modes of issuance set up in tenant. Quitting...")
        sys.exit(1)
    if not any(i for i in m_o_is if i["name"].lower() == "unspecified"):
        logger.critical(
            "Mode of issuance 'unspecified' missing in tenant "
            "configuration. Please add this to continue. Quitting..."
        )
        sys.exit(1)
    return next(i["id"] for i in m_o_is if i["name"].lower() == "unspecified")


def get_custom_bib_id(marc_record: Record, field_string: str):
    if field_keys := field_string.split("$", maxsplit=1):
        try:
            if len(field_keys) == 2:
                return [marc_record[field_keys[0]][field_keys[1]]]
            else:
                return [marc_record[field_keys[0]].value()]
        except Exception as e:
            raise TransformationRecordFailedError(
                "unknown identifier",
                data_value=marc_record.as_json(),
                code="BIB-CUSTOM-ID-MISSING",
                field=field_string,
            ) from e
    else:
        raise TransformationProcessError(
            "", 'Critical process issue. No "customBibIdField" specified in task configuration.'
        )


def get_iii_bib_id(marc_record: Record) -> List[str]:
    try:
        return [marc_record["907"]["a"]]
    except Exception as e:
        raise TransformationRecordFailedError(
            "unknown identifier",
            data_value=marc_record.as_json(),
            code="BIB-SIERRA-ID-MISSING",
        ) from e
