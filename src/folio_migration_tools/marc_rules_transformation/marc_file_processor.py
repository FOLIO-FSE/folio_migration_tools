"""MARC file processing orchestration.

Orchestrates the processing of MARC records through the transformation pipeline.
Handles record reading, validation, transformation via rules mappers, and output
writing. Manages error handling, progress reporting, and batch processing.
"""

import logging
import os
import sys
import time
import traceback
from typing import BinaryIO, Dict, List, Set, TextIO

from folio_uuid.folio_namespaces import FOLIONamespaces
from pymarc import Field, Record, Subfield

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.folder_structure import FolderStructure
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import FileDefinition, HridHandling
from folio_migration_tools.marc_rules_transformation.rules_mapper_base import (
    RulesMapperBase,
)
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.report_store import get_active_store

logger = logging.getLogger(__name__)


class MarcFileProcessor:
    def __init__(
        self,
        mapper: RulesMapperBase,
        folder_structure: FolderStructure,
        created_objects_file: TextIO,
    ):
        """Initialize MARC file processor for processing MARC records.

        Args:
            mapper (RulesMapperBase): MARC rules mapper for transformations.
            folder_structure (FolderStructure): Folder structure for file paths.
            created_objects_file (TextIO): File handle for writing created objects.
        """
        self.object_type: FOLIONamespaces = folder_structure.object_type
        self.folder_structure: FolderStructure = folder_structure
        self.mapper: RulesMapperBase = mapper
        self.created_objects_file: TextIO = created_objects_file
        self.failed_records_transformation_file: BinaryIO = open(
            self.folder_structure.failed_records_transformation_file, "wb+"
        )
        if mapper.create_source_records and any(
            x.create_source_records for x in mapper.task_configuration.files
        ):
            self.srs_records_file: TextIO = open(self.folder_structure.srs_records_path, "w+")
        if getattr(mapper.task_configuration, "data_import_marc", False):
            self.data_import_marc_file: BinaryIO = open(
                self.folder_structure.data_import_marc_path, "wb+"
            )
        self.unique_001s: Set[str] = set()
        self.failed_records_count: int = 0
        self.records_count: int = 0
        self.start: float = time.time()
        self.legacy_ids: Set[str] = set()
        if self.object_type == FOLIONamespaces.holdings and self.mapper.create_source_records:
            logger.info("Loading Parent HRID map for SRS creation")
            self.parent_hrids = {entity[1]: entity[2] for entity in mapper.parent_id_map.values()}

    def process_record(self, idx: int, marc_record: Record, file_def: FileDefinition):
        """Processes a marc holdings record and saves it.

        Args:
            idx (int): Index in file being parsed
            marc_record (Record): _description_
            file_def (FileDefinition): _description_

        Raises:
            TransformationProcessError: _description_
            TransformationRecordFailedError: _description_
        """
        success = True
        folio_recs = []
        ids_added_to_map: List[str] = []
        self.records_count += 1
        store = get_active_store()
        file_index = idx
        if store and not store.has_current_record():
            # The reader normally sets the record with the original bytes of the source file
            store.set_current_record(
                str(idx),
                file_def.file_name,
                file_index,
                "marc",
                marc_record.as_marc,
                kind="file_index",
                synthetic_ids=[str(idx)],
            )
        try:
            # Transform the MARC21 to a FOLIO record
            try:
                legacy_ids = self.mapper.get_legacy_ids(marc_record, idx)
            except ValueError as e:
                raise TransformationRecordFailedError(
                    f"{idx} in {file_def.file_name}",
                    message=str(e),
                    data_value=idx,
                    code="MARC-LEGACY-ID-ERROR",
                ) from e
            if not legacy_ids:
                raise TransformationRecordFailedError(
                    f"Index in file: {idx}", data_value=idx, code="MARC-LEGACY-ID-NOT-FOUND"
                )
            if store:
                store.add_current_ids(legacy_ids)
            folio_recs = self.mapper.parse_record(marc_record, file_def, legacy_ids)
            for idx, folio_rec in enumerate(folio_recs):
                if idx == 0:
                    filtered_legacy_ids = self.get_valid_folio_record_ids(
                        legacy_ids, self.legacy_ids, self.mapper.migration_report
                    )
                    ids_added_to_map = self.add_legacy_ids_to_map(folio_rec, filtered_legacy_ids)

                    if file_def.create_source_records and self.mapper.create_source_records:
                        self.save_srs_record(
                            marc_record,
                            file_def,
                            folio_rec,
                            legacy_ids,
                            self.object_type,
                        )

                    self.save_marc_record(marc_record, file_def, folio_rec, self.object_type)
                Helper.write_to_file(self.created_objects_file, folio_rec)
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Inventory records written to disk")
                )
                self.exit_on_too_many_exceptions()
            if store and folio_recs:
                store.record_outcome("created", folio_recs[0].get("id"), folio_recs[0].get("hrid"))

        except TransformationRecordFailedError as error:
            success = False
            wrapped = TransformationRecordFailedError(
                f"{error.index_or_id} in {file_def.file_name}",
                "" if error.code else error.message,
                error.data_value,
                error.location,
                code=error.code,
                **error.params,
            )
            wrapped.record_ref = error.record_ref or error.index_or_id
            raise wrapped from error
        except TransformationProcessError as tpe:
            raise TransformationProcessError(
                f"{tpe.index_or_id} in {file_def.file_name}", tpe.message, tpe.data_value
            ) from tpe
        except Exception as inst:
            success = False
            traceback.print_exc()
            logger.exception(type(inst))
            logger.exception(inst.args)
            logger.exception(inst)
            logger.exception(marc_record)
            logger.exception(folio_recs)
            raise TransformationProcessError("", inst.args, "") from inst
        finally:
            if not success:
                if store:
                    store.record_outcome("failed")
                self.failed_records_count += 1
                self.failed_records_transformation_file.write(marc_record.as_marc())
                remove_from_id_map = getattr(self.mapper, "remove_from_id_map", None)
                if callable(remove_from_id_map) and ids_added_to_map:
                    self.mapper.remove_from_id_map(ids_added_to_map)

    def save_marc_record(
        self,
        marc_record: Record,
        file_def: FileDefinition,
        folio_rec: Dict,
        object_type: FOLIONamespaces,
    ):
        if (
            getattr(self.mapper.task_configuration, "data_import_marc", False)
            and file_def.data_import_marc
        ):
            self.mapper.save_data_import_marc_record(
                self.data_import_marc_file,
                object_type,
                marc_record,
                folio_rec,
            )
        else:
            self.mapper.migration_report.add_general_statistics(
                i18n_t("FOLIO-only instances created (no Data Import MARC record written)")
            )

    def save_srs_record(
        self,
        marc_record: Record,
        file_def: FileDefinition,
        folio_rec: Dict,
        legacy_ids: List[str],
        object_type: FOLIONamespaces,
    ):
        if object_type in [FOLIONamespaces.holdings]:
            if "008" in marc_record and len(marc_record["008"].data) > 32:
                remain, rest = (
                    marc_record["008"].data[:32],
                    marc_record["008"].data[32:],
                )
                marc_record["008"].data = remain
                self.mapper.migration_report.add(
                    "MarcValidation",
                    i18n_t("008 length invalid. '%{rest}' was stripped out", rest=rest),
                )
            self.add_mapped_location_code_to_record(marc_record, folio_rec)
            new_004 = Field(tag="004", data=self.parent_hrids[folio_rec["instanceId"]])
            marc_record.remove_fields("004")
            marc_record.add_ordered_field(new_004)
            for former_id in legacy_ids:
                if self.mapper.task_configuration.hrid_handling == HridHandling.default:
                    new_035 = Field(
                        tag="035",
                        indicators=[" ", " "],
                        subfields=[Subfield(code="a", value=former_id)],
                    )
                    marc_record.add_ordered_field(new_035)
        self.mapper.save_source_record(
            self.srs_records_file,
            self.object_type,
            self.mapper.folio_client,
            marc_record,
            folio_rec,
            legacy_ids,
            file_def.discovery_suppressed,
        )
        self.mapper.migration_report.add_general_statistics(i18n_t("SRS records written to disk"))

    def add_mapped_location_code_to_record(self, marc_record: Record, folio_rec: Dict):
        location_code = next(
            (
                location["code"]
                for location in self.mapper.folio_client.locations
                if location["id"] == folio_rec["permanentLocationId"]
            ),
            None,
        )
        if "852" not in marc_record:
            raise TransformationRecordFailedError("", code="MARC-NO-852")
        first_852 = marc_record.get_fields("852")[0]
        first_852.delete_subfield("b")
        while old_b := first_852.delete_subfield("b"):
            first_852.add_subfield("x", old_b, 0)
            self.mapper.migration_report.add(
                "LocationMapping", i18n_t("Additional 852$b was moved to 852$x")
            )
        first_852.add_subfield("b", location_code, 0)
        self.mapper.migration_report.add(
            "LocationMapping", i18n_t("Set 852 to FOLIO location code")
        )

    def exit_on_too_many_exceptions(self):
        if (
            self.failed_records_count / (self.records_count + 1)
            > (self.mapper.library_configuration.failed_percentage_threshold / 100)
            and self.failed_records_count
            > self.mapper.library_configuration.failed_records_threshold
        ):
            logger.critical("More than 20 percent of the records have failed. Halting")
            sys.exit(1)

    @staticmethod
    def get_valid_folio_record_ids(
        legacy_ids: List[str],
        folio_record_identifiers: Set[str],
        migration_report: MigrationReport,
    ) -> List[str]:
        new_ids: Dict[str, None] = {}
        for legacy_id in legacy_ids:
            if legacy_id not in folio_record_identifiers:
                new_ids[legacy_id] = None
            else:
                migration_report.add_general_statistics(
                    i18n_t("Duplicate MARC record identifiers ")
                )
        if not any(new_ids):
            s = i18n_t("Failed records. No unique record identifiers in legacy record")
            migration_report.add_general_statistics(s)
            raise TransformationRecordFailedError(
                "-".join(legacy_ids),
                data_value="-".join(legacy_ids),
                code="MARC-DUPLICATE-IDENTIFIERS",
            )
        return list(new_ids)

    def wrap_up(self):
        """Finalizes the mapping by writing things out."""
        logger.info(
            "Saving map of %s old and new IDs to %s",
            len(self.mapper.id_map),
            self.folder_structure.id_map_path,
        )
        self.mapper.save_id_map_file(self.folder_structure.id_map_path, self.mapper.id_map)
        logger.info("%s records processed", self.records_count)
        with open(self.folder_structure.migration_reports_file, "w+") as report_file:
            self.mapper.migration_report.write_migration_report(
                i18n_t("MFHD records transformation report"),
                report_file,
                self.mapper.start_datetime,
            )
            Helper.print_mapping_report(
                report_file,
                self.mapper.parsed_records,
                self.mapper.mapped_folio_fields,
                self.mapper.mapped_legacy_fields,
            )
        if hasattr(self, "srs_records_file"):
            self.srs_records_file.seek(0)
            if not self.srs_records_file.seek(0):
                os.remove(self.srs_records_file.name)
            self.srs_records_file.close()
        if hasattr(self, "data_import_marc_file"):
            self.data_import_marc_file.seek(0)
            if not self.data_import_marc_file.read(1):
                os.remove(self.data_import_marc_file.name)
            self.data_import_marc_file.close()
        self.failed_records_transformation_file.seek(0)
        if not self.failed_records_transformation_file.read(1):
            os.remove(self.failed_records_transformation_file.name)
        self.failed_records_transformation_file.close()
        self.mapper.wrap_up()

        logger.info("Transformation report written to %s", report_file.name)
        logger.info("Processor is done.")

    def add_legacy_ids_to_map(self, folio_rec: Dict, filtered_legacy_ids: List[str]) -> List[str]:
        """Add legacy IDs to the mapper's ID map.

        Args:
            folio_rec (Dict): The transformed FOLIO record.
            filtered_legacy_ids (List[str]): Legacy IDs that passed deduplication.

        Returns:
            List[str]: The legacy IDs that were actually added to the map.

        Raises:
            TransformationRecordFailedError: If a legacy ID is already in the map.
        """
        added: List[str] = []
        for legacy_id in filtered_legacy_ids:
            self.legacy_ids.add(legacy_id)
            if legacy_id not in self.mapper.id_map:
                self.mapper.id_map[legacy_id] = self.mapper.get_id_map_tuple(
                    legacy_id, folio_rec, self.object_type
                )
                added.append(legacy_id)
            else:
                raise TransformationRecordFailedError(
                    legacy_id,
                    data_value=",".join(filtered_legacy_ids),
                    code="MARC-LEGACY-ID-IN-MAP",
                )
        return added
