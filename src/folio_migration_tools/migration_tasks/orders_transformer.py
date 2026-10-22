"""Purchase orders transformation task.

Transforms purchase order data from CSV files to FOLIO Orders. Handles composite
orders with embedded purchase order lines, acquisition units, and vendor references.
"""

import csv
import ctypes
import json
import logging
import sys
import time
from typing import Annotated, List, Literal

from deepdiff import DeepDiff
from folio_uuid.folio_namespaces import FOLIONamespaces
from pydantic import Field

from folio_migration_tools.report_store import capture_row
from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    LibraryConfiguration,
)
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.mapping_file_transformation.order_mapper import (
    CompositeOrderMapper,
)
from folio_migration_tools.migration_tasks.migration_task_base import (
    MigrationTaskBase,
)
from folio_migration_tools.task_configuration import AbstractTaskConfiguration

logger = logging.getLogger(__name__)

csv.field_size_limit(int(ctypes.c_ulong(-1).value // 2))


# Read files and do some work
class OrdersTransformer(MigrationTaskBase):
    class TaskConfiguration(AbstractTaskConfiguration):
        """Task configuration for OrdersTransformer."""

        name: Annotated[
            str,
            Field(
                title="Task name",
                description="The name of the task.",
            ),
        ]
        migration_task_type: Annotated[
            str,
            Field(
                title="Migration task type",
                description="Type of the migration task.",
            ),
        ]
        files: Annotated[
            List[FileDefinition],
            Field(
                title="Files",
                description="List of the files.",
            ),
        ]
        orders_mapping_file_name: Annotated[
            str,
            Field(
                title="Orders Mapping File Name",
                description="File name for orders mapping.",
            ),
        ]
        organizations_code_map_file_name: Annotated[
            str,
            Field(
                title="Organizations Code Map File Name",
                description=(
                    "Optional file name for mapping legacy vendor values to FOLIO organization "
                    "codes (one legacy column plus folio_code). If empty or missing, the vendor "
                    "value is looked up as a FOLIO organization code. By default is empty string."
                ),
            ),
        ] = ""
        acquisition_method_map_file_name: Annotated[
            str,
            Field(
                title="Acquisition Method Map File Name",
                description="File name for acquisition method mapping.",
            ),
        ]
        payment_status_map_file_name: Annotated[
            str,
            Field(
                title="Payment Status Map File Name",
                description=("File name for payment status mapping. By default is empty string."),
            ),
        ] = ""
        receipt_status_map_file_name: Annotated[
            str,
            Field(
                title="Receipt Status Map File Name",
                description=("File name for receipt status mapping. By default is empty string."),
            ),
        ] = ""
        workflow_status_map_file_name: Annotated[
            str,
            Field(
                title="Workflow Status Map File Name",
                description=("File name for workflow status mapping. By default is empty string."),
            ),
        ] = ""
        location_map_file_name: Annotated[
            str,
            Field(
                title="Location Map File Name",
                description=("File name for location mapping. By default is empty string."),
            ),
        ] = ""
        funds_map_file_name: Annotated[
            str,
            Field(
                title="Funds Map File Name",
                description=("File name for funds mapping. By default is empty string."),
            ),
        ] = ""
        funds_expense_class_map_file_name: Annotated[
            str,
            Field(
                title="Funds Expense Class Map File Name",
                description=(
                    "File name for funds expense class mapping. By default is empty string."
                ),
            ),
        ] = ""
        material_type_map_file_name: Annotated[
            str,
            Field(
                title="Material Type Map File Name",
                description=(
                    "Optional file name for mapping legacy values to FOLIO material types "
                    "(by name) for physical and e-resource order line material types. "
                    "By default is empty string."
                ),
            ),
        ] = ""

        acquisition_unit_map_file_name: Annotated[
            str,
            Field(
                title="Acquisition Unit Map File Name",
                description=(
                    "Optional file name for mapping legacy values to FOLIO acquisition unit "
                    "names for the order's acqUnitIds. Without it, mapped values are unit "
                    "names or UUIDs. By default is empty string."
                ),
            ),
        ] = ""

        expense_class_check: Annotated[
            Literal["fail", "warn", "off"],
            Field(
                title="Expense Class Check",
                description=(
                    "What to do when a fund distribution's expense class is not in an Active "
                    "budget of the fund (or is inactive there, for Open orders). 'fail' fails "
                    "the record, 'warn' logs it and counts it in the report but keeps the "
                    "record, and 'off' does not check expense classes. By default is 'fail'."
                ),
            ),
        ] = "fail"

    @staticmethod
    def get_object_type() -> FOLIONamespaces:
        return FOLIONamespaces.orders

    def __init__(
        self,
        task_config: TaskConfiguration,
        library_config: LibraryConfiguration,
        folio_client,
        use_logging: bool = True,
    ):
        """Initialize OrdersTransformer for purchase order transformations.

        Args:
            task_config (TaskConfiguration): Orders transformation configuration.
            library_config (LibraryConfiguration): Library configuration.
            folio_client: FOLIO API client.
            use_logging (bool): Whether to set up task logging.
        """
        csv.register_dialect("tsv", delimiter="\t")

        super().__init__(library_config, task_config, folio_client, use_logging)
        self.object_type_name = self.get_object_type().name
        self.task_config = task_config
        self.task_configuration = self.task_config
        self.files = self.list_source_files()
        self.total_records = 0
        self.current_folio_record: dict = {}
        self.orders_map = self.setup_records_map(
            self.folder_structure.mapping_files_folder / self.task_config.orders_mapping_file_name
        )
        self.results_path = self.folder_structure.created_objects_path
        self.failed_files: List[str] = []

        self.folio_keys = []
        self.folio_keys = MappingFileMapperBase.get_mapped_folio_properties_from_map(
            self.orders_map
        )
        self.minted_ids: set = set()

        self.mapper = CompositeOrderMapper(
            self.folio_client,
            self.library_configuration,
            self.task_configuration,
            self.orders_map,
            self.load_ref_data_mapping_file(  # Optional
                "organizationsMap",
                self.folder_structure.mapping_files_folder
                / self.task_config.organizations_code_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_instance_id_map(True),
            self.load_ref_data_mapping_file(
                "acquisitionMethod",
                self.folder_structure.mapping_files_folder
                / self.task_config.acquisition_method_map_file_name,
                self.folio_keys,
            ),
            self.load_ref_data_mapping_file(  # Not required, on POL
                "paymentStatus",
                self.folder_structure.mapping_files_folder
                / self.task_config.payment_status_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_ref_data_mapping_file(  # Not required, on POL
                "receiptStatus",
                self.folder_structure.mapping_files_folder
                / self.task_config.receipt_status_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_ref_data_mapping_file(  # Not required
                "workflowStatus",
                self.folder_structure.mapping_files_folder
                / self.task_config.workflow_status_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_ref_data_mapping_file(
                "locationMap",
                self.folder_structure.mapping_files_folder
                / self.task_config.location_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_ref_data_mapping_file(  # Required if there was is a fund.
                "fundsMap",
                self.folder_structure.mapping_files_folder / self.task_config.funds_map_file_name,
                self.folio_keys,
                True,
            ),
            self.load_ref_data_mapping_file(  # Todo: The property in the schema has no type
                "fundsExpenseClassMap",
                self.folder_structure.mapping_files_folder
                / self.task_config.funds_expense_class_map_file_name,
                self.folio_keys,
                False,
            ),
            self.load_ref_data_mapping_file(  # Optional
                "materialTypeMap",
                self.folder_structure.mapping_files_folder
                / self.task_config.material_type_map_file_name,
                self.folio_keys,
                False,
            ),
            self._load_create_inventory_defaults(),
            self._load_po_lines_limit(),
            self.load_ref_data_mapping_file(  # Optional
                "acquisitionUnitMap",
                self.folder_structure.mapping_files_folder
                / self.task_config.acquisition_unit_map_file_name,
                self.folio_keys,
                False,
            ),
        )

    def _load_create_inventory_defaults(self) -> dict:
        """Read the tenant's default inventory interaction for POLs that leave it empty.

        Best effort: if the setting cannot be read, "None" is assumed for every kind.
        """
        try:
            settings = self.folio_client.folio_get(
                "/orders-storage/settings", "settings", query="key==createInventory"
            )
            return json.loads(settings[0]["value"]) if settings else {}
        except Exception as exception:
            logging.warning(
                "Could not read the tenant createInventory defaults (%s). "
                "Assuming no inventory is created for POLs that leave it empty.",
                exception,
            )
            return {}

    def _load_po_lines_limit(self) -> int | None:
        """Read the tenant's limit on PO lines per order (setting poLines-limit).

        Best effort: None, meaning the limit is not checked, if the setting is missing or
        cannot be read.
        """
        try:
            settings = self.folio_client.folio_get(
                "/orders-storage/settings", "settings", query="key==poLines-limit"
            )
            return int(settings[0]["value"]) if settings else None
        except Exception as exception:
            logging.warning(
                "Could not read the tenant PO line limit (%s). It is not checked.", exception
            )
            return None

    def list_source_files(self):
        files = []
        for f in self.task_config.files:
            file_path = self.folder_structure.data_folder / self.object_type_name / f.file_name

            if not file_path.is_file():
                print(f"\n\nERROR: File defined in task not found - {f.file_name}")
                raise TransformationProcessError(
                    f"\n\nERROR: File defined in task not found - {f.file_name}"
                )
            files.append(file_path)
        logger.info("Files to process:")
        for filename in files:
            logger.info("\t%s", filename)
        return files

    def process_single_file(self, filename):
        with open(filename, encoding="utf-8-sig") as records_file:
            self.mapper.migration_report.add_general_statistics(
                i18n_t("Number of files processed")
            )
            start = time.time()
            records_processed = 0
            for idx, record in enumerate(self.mapper.get_objects(records_file, filename)):
                capture_row(idx, filename, record)
                records_processed += 1

                try:
                    # Print first legacy record, then first transformed record
                    if idx == 0:
                        logger.info("First legacy record:")
                        logger.info(json.dumps(record, indent=4))

                    folio_rec, legacy_id = self.mapper.map_order_with_notes(record, f"row {idx}")

                    self.mapper.migration_report.add_general_statistics(
                        i18n_t("TOTAL Purchase Order Lines created")
                    )

                    self.merge_into_orders_with_embedded_pols(folio_rec)

                except TransformationProcessError as process_error:
                    self.mapper.handle_transformation_process_error(idx, process_error)
                except TransformationRecordFailedError as error:
                    self.mapper.handle_transformation_record_failed_error(idx, error)
                except Exception as excepion:
                    self.mapper.handle_generic_exception(idx, excepion)

                # TODO Rewrite to base % value on number of rows in file
                if idx > 1 and idx % 50 == 0:
                    elapsed = idx / (time.time() - start)
                    elapsed_formatted = "{0:.4g}".format(elapsed)
                    logger.info(  # pylint: disable=logging-fstring-interpolation
                        f"{idx:,} records processed. Recs/sec: {elapsed_formatted} "
                    )

            self.total_records += records_processed

            logger.info(  # pylint: disable=logging-fstring-interpolation
                f"Done processing {filename} containing {records_processed:,} records. "
                f"Total records processed: {self.total_records:,}"
            )
            logger.info("Storing last record to disk")
            Helper.write_to_file(self.results_file, self.current_folio_record)
            self.mapper.migration_report.add_general_statistics(
                i18n_t("TOTAL Purchase Orders created")
            )
            self.current_folio_record = {}

    async def do_work(self):
        logger.info("Getting started!")
        with open(self.folder_structure.created_objects_path, "w+") as results_file:
            self.results_file = results_file
            for file in self.files:
                logger.info("Processing %s", file)
                try:
                    print(file)
                    self.process_single_file(file)
                except Exception as ee:
                    error_str = (
                        f"Processing of {file} failed:\n{ee}."
                        "Check source files for empty lines or missing reference data"
                    )
                    logger.exception(error_str)
                    self.mapper.migration_report.add("FailedFiles", f"{file} - {ee}")
                    sys.exit()

    async def wrap_up(self):
        logger.info("Done. Wrapping up...")
        self.extradata_writer.flush()
        with open(self.folder_structure.migration_reports_file, "w") as migration_report_file:
            logger.info(
                "Writing migration- and mapping report to %s",
                self.folder_structure.migration_reports_file,
            )
            self.mapper.migration_report.write_migration_report(
                i18n_t("Pruchase Orders and Purchase Order Lines Transformation Report"),
                migration_report_file,
                self.start_datetime,
            )

            Helper.print_mapping_report(
                migration_report_file,
                self.total_records,
                self.mapper.mapped_folio_fields,
                self.mapper.mapped_legacy_fields,
            )
        with open(self.folder_structure.migration_reports_raw_file, "w") as raw_report_file:
            self.mapper.migration_report.write_json_report(raw_report_file)
        self.close_report_store()
        logger.info("All done!")

    def merge_into_orders_with_embedded_pols(self, folio_rec):
        # Handle merging and storage
        if not self.current_folio_record:
            self.current_folio_record = folio_rec
        if folio_rec["id"] != self.current_folio_record["id"]:
            # Writes record to file
            Helper.write_to_file(self.results_file, self.current_folio_record)
            self.mapper.migration_report.add_general_statistics(
                i18n_t("TOTAL Purchase Orders created")
            )
            self.current_folio_record = folio_rec

        else:
            # Merge if possible
            diff = DeepDiff(self.current_folio_record, folio_rec)
            if self.mapper.po_lines_key in diff.affected_root_keys:
                self.current_folio_record.get(self.mapper.po_lines_key, []).extend(
                    folio_rec.get(self.mapper.po_lines_key, [])
                )
                self.mapper.migration_report.add_general_statistics(
                    i18n_t("Rows merged to create Purchase Orders")
                )
            for key in diff.affected_paths:
                self.mapper.migration_report.add("DiffsBetweenOrders", key)
