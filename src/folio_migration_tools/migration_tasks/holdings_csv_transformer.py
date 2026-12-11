"""Holdings records transformation from CSV files.

Transforms holdings records from CSV/TSV files to FOLIO Holdings records using
mapping files. Handles bound-with relationships, location mapping, and statistical
code assignments.
"""

import csv
import ctypes
import json
import logging
import sys
import time
import traceback
from typing import Annotated, Dict, List, Optional

from folio_uuid.folio_namespaces import FOLIONamespaces
from httpx import HTTPError
from pydantic import Field

from folio_migration_tools.report_store import (
    ReferenceRows,
    capture_reference_file,
    capture_row,
    clear_after,
    record_outcome,
)
from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.holdings_helper import HoldingsHelper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    HridHandling,
    LibraryConfiguration,
)
from folio_migration_tools.mapping_file_transformation.holdings_mapper import (
    HoldingsMapper,
)
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.marc_rules_transformation.hrid_handler import HRIDHandler
from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
from folio_migration_tools.task_configuration import AbstractTaskConfiguration

logger = logging.getLogger(__name__)

csv.field_size_limit(int(ctypes.c_ulong(-1).value // 2))
csv.register_dialect("tsv", delimiter="\t")


class HoldingsCsvTransformer(MigrationTaskBase):
    class TaskConfiguration(AbstractTaskConfiguration):
        """Task configuration for HoldingsCsvTransformer."""

        name: Annotated[
            str,
            Field(
                title="Task name",
                description="Name of the task",
            ),
        ]
        migration_task_type: Annotated[
            str,
            Field(
                title="Migration task type",
                description="Type of migration task",
            ),
        ]
        hrid_handling: Annotated[
            HridHandling,
            Field(
                title="HRID handling",
                description=("Determining how the HRID generation should be handled."),
            ),
        ]
        files: Annotated[
            List[FileDefinition],
            Field(
                title="Files",
                description="List of files",
            ),
        ]
        holdings_map_file_name: Annotated[
            str,
            Field(
                title="Holdings map file name",
                description="File name for holdings map",
            ),
        ]
        location_map_file_name: Annotated[
            str,
            Field(
                title="Location map file name",
                description="File name for location map",
            ),
        ]
        default_call_number_type_name: Annotated[
            str,
            Field(
                title="Default call number type name",
                description="Default name for call number type",
            ),
        ]
        previously_generated_holdings_files: Annotated[
            Optional[list[str]],
            Field(
                title="Previously generated holdings files",
                description=(
                    "List of previously generated holdings files. By default is empty list."
                ),
            ),
        ] = []
        fallback_holdings_type_id: Annotated[
            str,
            Field(
                title="Fallback holdings type ID",
                description="ID for fallback holdings type",
            ),
        ]
        holdings_type_uuid_for_boundwiths: Annotated[
            str,
            Field(
                title="Holdings Type for Boundwith Holdings",
                description=(
                    "UUID for a Holdings type (set in Settings->Inventory) "
                    "for Bound-with Holdings. Default is empty string."
                ),
            ),
        ] = ""
        call_number_type_map_file_name: Annotated[
            Optional[str],
            Field(
                title="Call number type map file name",
                description="File name for call number type map",
            ),
        ]
        holdings_merge_criteria: Annotated[
            Optional[list[str]],
            Field(
                title="Holdings merge criteria",
                description=(
                    "List of holdings merge criteria. "
                    "Default value is "
                    "['instanceId', 'permanentLocationId', 'callNumber']."
                ),
            ),
        ] = [
            "instanceId",
            "permanentLocationId",
            "callNumber",
        ]
        reset_hrid_settings: Annotated[
            Optional[bool],
            Field(
                title="Reset HRID settings",
                description=(
                    "At the end of the run reset FOLIO with the HRID settings. Default is FALSE."
                ),
            ),
        ] = False
        update_hrid_settings: Annotated[
            bool,
            Field(
                title="Update HRID settings",
                description=(
                    "At the end of the run update FOLIO with the HRID settings. Default is TRUE."
                ),
            ),
        ] = True
        statistical_codes_map_file_name: Annotated[
            Optional[str],
            Field(
                title="Statistical code map file name",
                description=(
                    "Path to the file containing the mapping of statistical codes. "
                    "The file should be in TSV format with legacy_stat_code and folio_code columns."  # noqa: E501
                ),
            ),
        ] = ""
        holdings_note_type_map_file_name: Annotated[
            Optional[str],
            Field(
                title="Holdings note type map file name",
                description=(
                    "Optional file name for a holdings note type mapping table. "
                    "The file should be a TSV with legacy_note_type and folio_name columns. "
                    "When present, legacy codes are translated to FOLIO note type names before "
                    "UUID resolution. When absent, values are resolved directly as FOLIO names "
                    "or UUIDs."
                ),
            ),
        ] = ""

    task_configuration: TaskConfiguration

    @staticmethod
    def get_object_type() -> FOLIONamespaces:
        return FOLIONamespaces.holdings

    def __init__(
        self,
        task_config: TaskConfiguration,
        library_config: LibraryConfiguration,
        folio_client,
        use_logging: bool = True,
    ):
        """Initialize HoldingsCsvTransformer for CSV holdings transformations.

        Args:
            task_config (TaskConfiguration): Holdings CSV transformation configuration.
            library_config (LibraryConfiguration): Library configuration.
            folio_client: FOLIO API client.
            use_logging (bool): Whether to set up task logging.
        """
        super().__init__(library_config, task_config, folio_client, use_logging)
        self.fallback_holdings_type = None
        self.folio_keys, self.holdings_field_map = self.load_mapped_fields()
        statcode_mapping = self.load_statistical_codes_map()
        try:
            self.bound_with_keys = set()
            self.mapper = HoldingsMapper(
                self.folio_client,
                self.holdings_field_map,
                self.load_location_map(),
                self.load_call_number_type_map(),
                self.load_instance_id_map(True),
                library_config,
                task_config,
                statcode_mapping,
                self.load_ref_data_mapping_file(
                    "holdingsNoteTypeId",
                    self.folder_structure.mapping_files_folder
                    / self.task_configuration.holdings_note_type_map_file_name,
                    self.folio_keys,
                    False,
                )
                if self.task_configuration.holdings_note_type_map_file_name
                else None,
            )
            self.holdings = {}
            # Legacy id of each source row -> the self.holdings key of the record it owns.
            # Resolved to holdings UUIDs in populate_holdings_id_map. This is what ties an
            # item to a single holdings record of a boundwith set; see merge_holding_in.
            self.legacy_id_to_holdings_key: Dict[str, str] = {}
            # UUID of each previously generated holdings record merged into another one while
            # loading -> the self.holdings key of the record it was merged into. Used to
            # re-point stale holdings_id_map entries in populate_holdings_id_map.
            self.merged_away_holdings: Dict[str, str] = {}
            self.total_records = 0
            self.holdings_id_map = self.load_id_map(self.folder_structure.holdings_id_map_path)
            self.results_path = self.folder_structure.created_objects_path
            self.holdings_types = list(
                self.folio_client.folio_get_all("/holdings-types", "holdingsTypes")
            )
            logger.info("%s\tholdings types in tenant", len(self.holdings_types))
            self.validate_merge_criterias()
            self.check_source_files(
                self.folder_structure.data_folder / "items", self.task_configuration.files
            )
            self.fallback_holdings_type = next(
                h
                for h in self.holdings_types
                if h["id"] == self.task_configuration.fallback_holdings_type_id
            )
            if not self.fallback_holdings_type:
                raise TransformationProcessError(
                    "",
                    (
                        "Holdings type with ID "
                        f"{self.task_configuration.fallback_holdings_type_id} "
                        "not found in FOLIO."
                    ),
                )
            logger.info(
                "%s will be used as default holdings type",
                self.fallback_holdings_type["name"],
            )
            previous_files = [
                f for f in self.task_configuration.previously_generated_holdings_files or [] if f
            ]
            if previous_files:
                self.holdings = HoldingsHelper.load_previously_generated_holdings(
                    [self.folder_structure.results_folder / f for f in previous_files],
                    self.task_configuration.holdings_merge_criteria,
                    self.mapper.migration_report,
                    self.task_configuration.holdings_type_uuid_for_boundwiths,
                    self.merged_away_holdings,
                )

            else:
                logger.info("No file of legacy holdings setup.")

            if (
                self.task_configuration.reset_hrid_settings
                and self.task_configuration.update_hrid_settings
            ):
                hrid_handler = HRIDHandler(
                    self.folio_client, HridHandling.default, self.mapper.migration_report, True
                )
                hrid_handler.reset_holdings_hrid_counter()

        except HTTPError as http_error:
            logger.critical(http_error)
            sys.exit(1)
        except (FileNotFoundError, TransformationProcessError) as process_error:
            logger.critical(process_error)
            logger.critical("Halting.")
            sys.exit(1)
        except json.JSONDecodeError as jde:
            raise jde
        except Exception as exception:
            logger.info("\n=======ERROR===========")
            logger.info(exception)
            logger.info("\n=======Stack Trace===========")
            traceback.print_exc()
            sys.exit(1)
        logger.info("Init done")

    def load_statistical_codes_map(self):
        """Load the statistical code map when the mapping file or a file definition uses it.

        A statistical_code set on a file definition is resolved through the same map as
        mapped statisticalCodeIds values, so it needs the map even when nothing is mapped.
        """
        if any(k for k in self.folio_keys if k.startswith("statisticalCodeIds")) or any(
            f.statistical_code for f in self.task_configuration.files
        ):
            return self.load_ref_data_mapping_file(
                "statisticalCodeIds",
                self.folder_structure.mapping_files_folder
                / self.task_configuration.statistical_codes_map_file_name,
                self.folio_keys,
                False,
            )
        return None

    def load_call_number_type_map(self):
        map_path = (
            self.folder_structure.mapping_files_folder
            / self.task_configuration.call_number_type_map_file_name
        )
        with open(map_path, "r") as callnumber_type_map_f:
            return self.load_ref_data_map_from_file(
                callnumber_type_map_f,
                "Found %s rows in call number type map",
                "callNumberTypeId",
                map_path,
            )

    def load_location_map(self):
        map_path = (
            self.folder_structure.mapping_files_folder
            / self.task_configuration.location_map_file_name
        )
        with open(map_path) as location_map_f:
            return self.load_ref_data_map_from_file(
                location_map_f, "Found %s rows in location map", "locationMap", map_path
            )

    def load_ref_data_map_from_file(self, file, message, role=None, path=None):
        ref_dat_map = list(csv.DictReader(file, dialect="tsv"))
        logger.info(message, len(ref_dat_map))
        if role and path:
            capture_reference_file(role, path, ref_dat_map)
            return ReferenceRows(ref_dat_map, role)
        return ref_dat_map

    def load_mapped_fields(self):
        holdings_map_path = (
            self.folder_structure.mapping_files_folder
            / self.task_configuration.holdings_map_file_name
        )
        capture_reference_file("mapping", holdings_map_path)
        with open(holdings_map_path) as holdings_mapper_f:
            holdings_map = json.load(holdings_mapper_f)
            logger.info("%s fields in holdings mapping file map", len(holdings_map["data"]))
            mapped_fields = MappingFileMapperBase.get_mapped_folio_properties_from_map(
                holdings_map
            )
            logger.info(
                "%s mapped fields in holdings mapping file map",
                len(list(mapped_fields)),
            )
            return mapped_fields, holdings_map

    async def do_work(self):
        logger.info("Starting....")
        for file_def in self.task_configuration.files:
            logger.info("Processing %s", file_def.file_name)
            try:
                self.process_single_file(file_def)
            except Exception as ee:
                error_str = (
                    f"Processing of {file_def.file_name} failed:\n{ee}."
                    "\nCheck source files for empty rows or missing reference data"
                )
                logger.critical(error_str)
                print(f"\n{error_str}\nHalting")
                sys.exit(1)
        logger.info(
            f"processed {self.total_records:,} records in "
            f"{len(self.task_configuration.files)} files"
        )

    async def wrap_up(self):
        logger.info("Done. Transformer wrapping up...")
        self.extradata_writer.flush()
        if any(self.holdings):
            logger.info(
                "Saving holdings created to %s",
                self.folder_structure.created_objects_path,
            )
            with open(self.folder_structure.created_objects_path, "w+") as holdings_file:
                for holding in self.holdings.values():
                    Helper.write_to_file(holdings_file, holding)
                    self.mapper.migration_report.add_general_statistics(
                        i18n_t("Holdings Records Written to disk")
                    )
            self.populate_holdings_id_map()
            self.mapper.save_id_map_file(
                self.folder_structure.holdings_id_map_path, self.holdings_id_map
            )
        self.write_reports(
            i18n_t("Holdings transformation report"),
            self.mapper.migration_report,
            (
                self.total_records,
                self.mapper.mapped_folio_fields,
                self.mapper.mapped_legacy_fields,
            ),
            time_started=self.mapper.start_datetime,
        )
        logger.info("All done!")
        self.clean_out_empty_logs()

    def populate_holdings_id_map(self):
        """Map the legacy ids of this run onto the holdings records that ended up carrying them.

        Previously loaded entries that point at a holdings record merged away while loading
        the previously generated holdings are re-pointed to the record it was merged into.
        Values in formerIds are never added to the map: holdings resolve by their own legacy
        ids only.
        """
        if self.merged_away_holdings:
            for legacy_id, entry in self.holdings_id_map.items():
                if entry[1] in self.merged_away_holdings:
                    self.holdings_id_map[legacy_id] = self.mapper.get_id_map_tuple(
                        legacy_id,
                        self.holdings[self.merged_away_holdings[entry[1]]],
                        self.object_type,
                    )
                    self.mapper.migration_report.add_general_statistics(
                        i18n_t("Holdings id map entries re-pointed to merged holdings")
                    )
        # The rows themselves decide which holdings record their items attach to. For a
        # boundwith set that is the first copy created from the row, not the last copy to be
        # merged into a bucket that happens to share the row's legacy id.
        for legacy_id, holdings_key in self.legacy_id_to_holdings_key.items():
            self.holdings_id_map[legacy_id] = self.mapper.get_id_map_tuple(
                legacy_id, self.holdings[holdings_key], self.object_type
            )

    def validate_merge_criterias(self):
        holdings_schema = self.folio_client.get_holdings_schema()
        properties = holdings_schema["properties"].keys()
        logger.info(properties)
        logger.info(self.task_configuration.holdings_merge_criteria)
        res = [
            mc for mc in self.task_configuration.holdings_merge_criteria if mc not in properties
        ]
        if any(res):
            logger.critical(
                (
                    "Merge criteria(s) is not a property of a holdingsrecord: %s"
                    "check the merge criteria names and try again"
                ),
                ", ".join(res),
            )
            sys.exit(1)

    def process_single_file(self, file_def: FileDefinition):
        full_path = self.folder_structure.data_folder / "items" / file_def.file_name
        with open(full_path, encoding="utf-8-sig") as records_file:
            self.mapper.migration_report.add_general_statistics(
                i18n_t("Number of files processed")
            )
            start = time.time()
            records_processed = 0
            for idx, legacy_record in clear_after(
                enumerate(self.mapper.get_objects(records_file, full_path))
            ):
                capture_row(idx, full_path, legacy_record, labels=[f"row # {idx}"])
                records_processed = idx + 1
                try:
                    self.mapper.verify_legacy_record(legacy_record, idx)
                    folio_rec, legacy_id = self.mapper.do_map(
                        legacy_record, f"row # {idx}", FOLIONamespaces.holdings
                    )
                    self.post_process_holding(folio_rec, legacy_id, file_def)
                except TransformationProcessError as process_error:
                    self.mapper.handle_transformation_process_error(idx, process_error)
                except TransformationRecordFailedError as error:
                    self.mapper.handle_transformation_record_failed_error(idx, error)
                except Exception as excepion:
                    self.mapper.handle_generic_exception(idx, excepion)
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Number of Legacy items in file")
                )
                if idx > 1 and idx % 10000 == 0:
                    elapsed = idx / (time.time() - start)
                    elapsed_formatted = "{0:.4g}".format(elapsed)
                    logger.info(f"{idx:,} records processed. Recs/sec: {elapsed_formatted} ")
            self.total_records = records_processed
            logger.info(
                f"Done processing {file_def.file_name} containing {self.total_records:,} records. "
                f"Total records processed: {self.total_records:,}"
            )

    def post_process_holding(self, folio_rec: dict, legacy_id: str, file_def: FileDefinition):
        HoldingsHelper.handle_notes(folio_rec)
        HoldingsHelper.remove_empty_holdings_statements(folio_rec)

        if not folio_rec.get("holdingsTypeId", ""):
            folio_rec["holdingsTypeId"] = self.fallback_holdings_type["id"]

        holdings_from_row = []
        all_instance_ids = folio_rec.get("instanceId", [])
        if len(all_instance_ids) == 1:
            # Normal case.
            folio_rec["instanceId"] = folio_rec["instanceId"][0]
            holdings_from_row.append(folio_rec)

        elif len(folio_rec.get("instanceId", [])) > 1:  # Bound-with.
            holdings_from_row.extend(self.create_bound_with_holdings(folio_rec, legacy_id))
        else:
            raise TransformationRecordFailedError(legacy_id, code="HOLD-NO-INSTANCE-ID-IN-ROW")

        for copy_idx, folio_holding in enumerate(holdings_from_row):
            self.mapper.perform_additional_mappings(legacy_id, folio_holding, file_def)
            holdings_key = self.merge_holding_in(folio_holding, all_instance_ids, legacy_id)
            if copy_idx == 0:
                # Items attach to the copy whose UUID derives from their own legacy id,
                # matching the behaviour of the other boundwith flavors.
                self.legacy_id_to_holdings_key[legacy_id] = holdings_key
            self.mapper.report_folio_mapping(folio_holding, self.mapper.schema)

    def create_bound_with_holdings(self, folio_holding, legacy_id: str):
        folio_holding["formerIds"] = explode_former_ids(folio_holding)
        return list(
            self.mapper.create_bound_with_holdings(
                folio_holding,
                folio_holding["instanceId"],
                self.task_configuration.holdings_type_uuid_for_boundwiths,
            )
        )

    def merge_holding_in(
        self, incoming_holding: dict, instance_ids: list[str], legacy_item_id: str
    ) -> str:
        """Merge newly generated holdings with existing ones and create boundwith parts.

        Args:
            incoming_holding (dict): The newly created FOLIO Holding
            instance_ids (list): the instance IDs tied to the current item
            legacy_item_id (str): Id of the Item the holding was generated from

        Returns:
            str: the key of the self.holdings entry the holding was merged into.
        """
        if len(instance_ids) > 1:
            # Is boundwith
            bw_key = (
                f"bw_{incoming_holding['instanceId']}_{incoming_holding['permanentLocationId']}_"
                f"{incoming_holding.get('callNumber', '')}_{'_'.join(sorted(instance_ids))}"
            )
            if bw_key not in self.bound_with_keys:
                self.bound_with_keys.add(bw_key)
                self.holdings[bw_key] = incoming_holding
                record_outcome("created", incoming_holding.get("id"))
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Unique BW Holdings created from Items")
                )
            else:
                self.merge_holding(bw_key, incoming_holding)
                record_outcome("merged", self.holdings[bw_key].get("id"))
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("BW Items found tied to previously created BW Holdings")
                )
            # Every copy of the set gets a boundwithPart for this item, whichever copy the
            # item itself is attached to.
            self.mapper.create_and_write_boundwith_part(
                legacy_item_id, self.holdings[bw_key]["id"]
            )
            return bw_key
        else:
            # Regular holding. Merge according to criteria
            new_holding_key = HoldingsHelper.to_key(
                incoming_holding,
                self.task_configuration.holdings_merge_criteria,
                self.mapper.migration_report,
                self.task_configuration.holdings_type_uuid_for_boundwiths,
            )
            if self.holdings.get(new_holding_key, None):
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Holdings already created from Item")
                )
                self.merge_holding(new_holding_key, incoming_holding)
                record_outcome("merged", self.holdings[new_holding_key].get("id"))
            else:
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Unique Holdings created from Items")
                )
                self.holdings[new_holding_key] = incoming_holding
                record_outcome("created", incoming_holding.get("id"))
            return new_holding_key

    def merge_holding(self, holdings_key: str, new_holdings_record: dict):
        self.holdings[holdings_key] = HoldingsHelper.merge_holding(
            self.holdings[holdings_key], new_holdings_record
        )


def explode_former_ids(folio_holding: dict):
    temp_ids = []
    for former_id in folio_holding.get("formerIds", []):
        if former_id.startswith("[") and former_id.endswith("]") and "," in former_id:
            ids = list(
                former_id[1:-1].replace('"', "").replace(" ", "").replace("'", "").split(",")
            )
            temp_ids.extend(ids)
        else:
            temp_ids.append(former_id)
    return temp_ids
