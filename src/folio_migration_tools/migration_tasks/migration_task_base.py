"""Base class and utilities for all migration tasks.

This module provides the abstract MigrationTaskBase class that all migration tasks
must inherit from. It handles common functionality including:
- Folder structure setup and management
- Logging configuration
- Reference data mapping file loading and validation
- MARC file processing workflows
- Error tracking and reporting
"""

import csv
import io
import json
import logging
import os
import sys
import time
from abc import abstractmethod
from datetime import datetime, timezone
from genericpath import isfile
from pathlib import Path
from typing import Annotated, Dict, List, Optional

import folioclient
import i18n
from folio_uuid.folio_namespaces import FOLIONamespaces
from folioclient import FolioClient
from pydantic import Field

from folio_migration_tools import issue_codes, library_configuration, task_configuration
from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.extradata_writer import ExtradataWriter
from folio_migration_tools.folder_structure import FolderStructure
from folio_migration_tools import __version__
from folio_migration_tools.helper import Helper
from folio_migration_tools.logging_config import setup_logging
from folio_migration_tools.mapping_file_transformation.ref_data_mapping import (
    RefDataMapping,
)
from folio_migration_tools.marc_rules_transformation.marc_file_processor import (
    MarcFileProcessor,
)
from folio_migration_tools.marc_rules_transformation.marc_reader_wrapper import (
    DEFAULT_MARC_RECORD_PREPROCESSORS,
    MARCReaderWrapper,
)
from folio_migration_tools.report_store import (
    ReferenceRows,
    ReportStore,
    capture_reference_file,
    get_active_store,
    installed_tool_version,
    set_active_store,
)
from folio_migration_tools.utils import is_uuid

logger = logging.getLogger(__name__)


class MigrationTaskBase:
    @staticmethod
    @abstractmethod
    def get_object_type() -> FOLIONamespaces:
        raise NotImplementedError()

    def __init__(
        self,
        library_configuration: library_configuration.LibraryConfiguration,
        task_configuration: task_configuration.AbstractTaskConfiguration,
        folio_client: folioclient.FolioClient,
        use_logging: bool = True,
    ):
        """Initialize base migration task with configurations and FOLIO client.

        Args:
            library_configuration: Library-specific configuration.
            task_configuration: Task-specific configuration.
            folio_client: FOLIO API client.
            use_logging (bool): Whether to set up task logging.
        """
        self.start_datetime = datetime.now(timezone.utc)
        self.task_configuration = task_configuration
        self.folio_client: FolioClient = folio_client
        self.library_configuration = library_configuration
        self.ecs_tenant_id = (
            task_configuration.ecs_tenant_id or library_configuration.ecs_tenant_id
        )
        if self.ecs_tenant_id:
            self.folio_client.tenant_id = self.ecs_tenant_id

        self.central_folder_structure: Optional[FolderStructure] = None
        if library_configuration.is_ecs and library_configuration.ecs_central_iteration_identifier:
            self.central_folder_structure = FolderStructure(
                library_configuration.base_folder,
                FOLIONamespaces.instances,
                task_configuration.name,
                library_configuration.ecs_central_iteration_identifier,
                library_configuration.add_time_stamp_to_file_names,
            )
        self.folder_structure: FolderStructure = FolderStructure(
            library_configuration.base_folder,
            self.get_object_type(),
            task_configuration.name,
            library_configuration.iteration_identifier,
            library_configuration.add_time_stamp_to_file_names,
        )

        self.object_type = self.get_object_type()
        try:
            self.folder_structure.setup_migration_file_structure()
            if self.central_folder_structure:
                self.central_folder_structure.setup_migration_file_structure()
            # Initiate Worker
        except FileNotFoundError as fne:
            logger.exception(fne)
        except TransformationProcessError as process_error:
            logger.critical(process_error)
            logger.critical("Halting...")
            sys.exit(1)
        self.num_exeptions: int = 0
        self.extradata_writer = ExtradataWriter(
            self.folder_structure.transformation_extra_data_path
        )

        # Initialize handler reference (may be set by setup_logging if use_logging=True)
        self.data_issue_file_handler: logging.Handler | None = None

        # Setup logging after folder_structure, library_configuration, and task_configuration
        # are initialized since setup_logging depends on all three
        self.report_store: ReportStore | None = None
        if use_logging:
            self.setup_logging()
            self.setup_report_store()
        logger.info("MigrationTaskBase init")
        logger.info(self.task_configuration.model_dump_json(indent=4))
        self.folder_structure.log_folder_structure()
        logger.info("MigrationTaskBase init done")

    @abstractmethod
    async def wrap_up(self):
        raise NotImplementedError()

    # Whether the report database stores legacy records when the configuration does not say.
    # Tasks that handle personal data set this to False.
    report_capture_legacy_records_default = True

    def setup_report_store(self):
        """Create the report database for this run and make it the active store.

        The database is a new file named for this run's timestamp; earlier runs are kept.
        A failure here is logged and the run continues without a database.
        """
        issue_codes.set_log_codes(self.task_configuration.log_issue_codes)
        try:
            self.report_store = ReportStore(self.folder_structure.migration_report_db_path)
            self.report_store.start_run(
                task_name=self.task_configuration.name,
                task_type=type(self).__name__,
                started=self.start_datetime.isoformat(),
                tool_version=installed_tool_version(),
                locale=i18n.get("locale") or "",
                config=self.task_configuration.model_dump(mode="json"),
                iteration_identifier=self.library_configuration.iteration_identifier,
                tenant_id=self.library_configuration.tenant_id or "",
                ecs_tenant_id=self.ecs_tenant_id or "",
            )
            settings = self.task_configuration.report_database
            capture = settings.capture_legacy_records
            if capture is None:
                capture = self.report_capture_legacy_records_default
            self.report_store.configure_privacy(capture, settings.mask_fields)
            self.report_store.build_search_index = settings.search_index
            self.report_store.capture_info_issue_records = settings.capture_info_issue_records
            if capture and not self.report_capture_legacy_records_default:
                masked = ", ".join(settings.mask_fields) or "none"
                logger.warning(
                    "Legacy records of this personal-data task are stored in the report "
                    "database. Masked fields: %s. Do not share the file unmasked.",
                    masked,
                )
            set_active_store(self.report_store)
            # A task can create its report before the store exists (the circulation tasks
            # do); register it, so its statistics are written to the database too
            if (report := getattr(self, "migration_report", None)) is not None:
                self.report_store.register_report(report)
        except Exception as ex:
            logger.warning("Could not create report database: %s", ex)
            self.report_store = None
            set_active_store(None)

    def close_report_store(self, status: str = "completed"):
        """Write collected report statistics to the database and close it.

        status is how the run ended: completed, failed or interrupted. Does nothing if the
        database is already closed, so the first call decides the status.
        """
        store = self.report_store
        if store is None or store.closed:
            return
        # Issues logged from here on belong to the run, not to the last record
        store.clear_current_record()
        try:
            if store.disabled:
                # Writes were failing: close what is there, marked failed, and do not try again
                store.close()
            else:
                store.finalize(datetime.now(timezone.utc).isoformat(), status)
        except Exception as ex:
            logger.warning("Could not write report database: %s", ex)
        finally:
            if get_active_store() is store or store.closed:
                set_active_store(None)

    def write_reports(
        self,
        report_title,
        migration_report,
        mapping_stats: Optional[tuple] = None,
        write_json: bool = True,
        time_started: Optional[datetime] = None,
    ):
        """Write the markdown report, the mapping tables and the raw JSON report.

        Args:
            report_title: Title of the markdown report.
            migration_report: The MigrationReport to write.
            mapping_stats: Optional (total_records, mapped_folio_fields,
                mapped_legacy_fields) to append the field mapping tables.
            write_json: Whether to also write the raw JSON report.
            time_started: Start time to report; defaults to the task's start time.
        """
        logger.info("Writing migration report to %s", self.folder_structure.migration_reports_file)
        with open(self.folder_structure.migration_reports_file, "w+") as report_file:
            migration_report.write_migration_report(
                report_title, report_file, time_started or self.start_datetime
            )
            if mapping_stats:
                Helper.print_mapping_report(report_file, *mapping_stats)
        if write_json:
            with open(self.folder_structure.migration_reports_raw_file, "w") as raw_report_file:
                migration_report.write_json_report(raw_report_file)

    def clean_out_empty_logs(self):
        self.close_report_store()
        _close_handler(self.data_issue_file_handler)
        if (
            self.folder_structure.data_issue_file_path.is_file()
            and os.stat(self.folder_structure.data_issue_file_path).st_size == 0
        ):
            logger.info("Removing data issues file since it is empty")
            os.remove(self.folder_structure.data_issue_file_path)
            logger.info("Removed data issues file since it was empty")

        if (
            self.folder_structure.failed_records_decode_file.is_file()
            and os.stat(self.folder_structure.failed_records_decode_file).st_size == 0
        ):
            os.remove(self.folder_structure.failed_records_decode_file)
            logger.info("Removed empty failed marc records file since it was empty")

        if (
            self.folder_structure.failed_records_transformation_file.is_file()
            and os.stat(self.folder_structure.failed_records_transformation_file).st_size == 0
        ):
            os.remove(self.folder_structure.failed_records_transformation_file)
            logger.info("Removed empty failed transformation records file since it was empty")

    @abstractmethod
    async def do_work(self):
        raise NotImplementedError

    @staticmethod
    def check_source_files(
        source_path: Path, file_defs: list[library_configuration.FileDefinition]
    ) -> None:
        """Lists the source data files. Special case since we use the Items folder for holdings.

        Args:
            source_path (Path): _description_
            file_defs (list[library_configuration.FileDefinition]): _description_

        Raises:
            TransformationProcessError: _description_

        """
        files = [source_path / f.file_name for f in file_defs if isfile(source_path / f.file_name)]
        ret_str = ", ".join(f.file_name for f in file_defs)

        if files and len(files) < len(file_defs):
            raise TransformationProcessError(
                "",
                f"Some files listed in task configuration not found in {source_path}."
                f"Listed files: {ret_str}",
            )
        if not any(files):
            raise TransformationProcessError(
                "",
                f"None of the files listed in task configuration found in {source_path}."
                f"Listed files: {ret_str}",
            )
        logger.info("Files to process:")
        for filename in files:
            logger.info("\t%s", filename)

    def load_instance_id_map(self, raise_if_empty=True) -> dict:
        """Load instance ID maps for holdings and other transformations.

        Handles ECS environments where instances are transformed for central and
        data tenants separately, but data tenants need central tenant instance IDs.
        """
        map_files = []
        instance_id_map = {}
        if self.library_configuration.is_ecs and self.central_folder_structure:
            logger.info(
                "Loading ECS central tenant instance id map from %s",
                self.central_folder_structure.instance_id_map_path,
            )
            instance_id_map = self.load_id_map(
                self.central_folder_structure.instance_id_map_path,
                raise_if_empty=False,
            )
            map_files.append(str(self.central_folder_structure.instance_id_map_path))
            logger.info(
                "Loading member tenant isntance id map from %s",
                self.folder_structure.instance_id_map_path,
            )
        instance_id_map = self.load_id_map(
            self.folder_structure.instance_id_map_path,
            raise_if_empty=False,
            existing_id_map=instance_id_map,
        )
        map_files.append(str(self.folder_structure.instance_id_map_path))
        if not any(instance_id_map) and raise_if_empty:
            map_file_paths = ", ".join(map_files)
            raise TransformationProcessError("", "Instance id map is empty", map_file_paths)
        return instance_id_map

    @staticmethod
    def load_id_map(map_path, raise_if_empty=False, existing_id_map=None):
        if not isfile(map_path):
            logger.warning("No legacy id map found at %s. Will build one from scratch", map_path)
            return {}
        id_map = existing_id_map or {}
        loaded_rows = len(id_map)
        with open(map_path) as id_map_file:
            for index, json_string in enumerate(id_map_file, start=1):
                loaded_rows = index
                # {"legacy_id", "folio_id","suppressed"}
                map_tuple = json.loads(json_string)
                if loaded_rows % 500000 == 0:
                    print(
                        f"{loaded_rows + 1} ids loaded to map. Last Id: {map_tuple[0]}          ",
                        end="\r",
                    )

                id_map[map_tuple[0]] = map_tuple
        logger.info("Loaded %s migrated IDs from %s", loaded_rows, id_map_file.name)
        if not any(id_map) and raise_if_empty:
            raise TransformationProcessError("", "Legacy id map is empty", map_path)
        return id_map

    @staticmethod
    def add_argument(parser, destination, help, **kwargs):
        parser.add_argument(dest=destination, help=help, **kwargs)

    def setup_logging(self):
        """Set up logging for the migration task.

        Uses the centralized logging configuration with RichHandler for console
        output that properly coordinates with Rich progress bars. Sets up file
        handlers for persistent logging and data issues.
        """
        debug = self.library_configuration.log_level_debug

        # Use the centralized logging setup
        setup_logging(
            debug=debug,
            log_file=self.folder_structure.transformation_log_path,
            data_issues_file=self.folder_structure.data_issue_file_path,
            task_name=self.task_configuration.name,
        )

        # Keep a reference to the data issues handler for cleanup
        # Handlers are attached to the root logger by setup_logging()
        root_logger = logging.getLogger()
        self.data_issue_file_handler = None
        for handler in root_logger.handlers:
            if isinstance(handler, logging.FileHandler) and handler.baseFilename == str(
                self.folder_structure.data_issue_file_path
            ):
                self.data_issue_file_handler = handler
                break

        logger.info("Logging set up")
        logger.info("FOLIO Migration Tools version: %s", __version__)

    def setup_records_map(self, mapping_file_path) -> Dict:
        capture_reference_file("mapping", Path(mapping_file_path))
        with open(mapping_file_path) as mapping_file:
            field_map = json.load(mapping_file)
            logger.info("%s fields present in record mapping file", len(field_map["data"]))
            mapped_fields = (
                f
                for f in field_map["data"]
                if f["legacy_field"] and f["legacy_field"] != "Not mapped"
            )
            logger.info("%s fields mapped in record mapping file", len(list(mapped_fields)))
            return field_map

    def log_and_exit_if_too_many_errors(self, error: TransformationRecordFailedError, idx):
        self.num_exeptions += 1
        error.log_it()
        if self.num_exeptions / (1 + idx) > 0.2 and self.num_exeptions > 5000:
            logger.fatal(
                f"Number of exceptions exceeded limit of "
                f"{self.num_exeptions}. and failure rate is "
                f"{self.num_exeptions / (1 + idx)} Stopping."
            )
            sys.exit(1)

    @staticmethod
    def print_progress(num_processed, start_time):
        if num_processed > 1 and num_processed % 10000 == 0:
            elapsed = num_processed / (time.time() - start_time)
            elapsed_formatted = "{0:.4g}".format(elapsed)
            logger.info(f"{num_processed:,} records processed. Recs/sec: {elapsed_formatted} ")

    def do_work_marc_transformer(
        self,
    ):
        logger.info("Starting....")
        if self.folder_structure.failed_records_decode_file.is_file():
            os.remove(self.folder_structure.failed_records_decode_file)
            logger.info("Removed failed decode records file to prevent duplicating data")
        if self.folder_structure.failed_records_transformation_file.is_file():
            os.remove(self.folder_structure.failed_records_transformation_file)
            logger.info("Removed failed transformation records file to prevent duplicating data")
        with open(self.folder_structure.created_objects_path, "w+") as created_records_file:
            self.processor = MarcFileProcessor(
                self.mapper, self.folder_structure, created_records_file
            )
            for file_def in self.task_configuration.files:
                MARCReaderWrapper.process_single_file(
                    file_def,
                    self.processor,
                    self.folder_structure.failed_records_decode_file,
                    self.folder_structure,
                )

    @staticmethod
    def validate_ref_data_mapping_lines(lines, num_of_columns):
        """Helper method to validate the structure of individual lines in a mapping file.

        Args:
            lines (list): List of lines in the mapping file
            num_of_columns (int): Number of columns expected in each line

        Returns:
            tuple: A tuple containing a list of invalid lines and a list of valid lines
        """
        invalid_lines = []
        valid_lines = []
        for idx, row in enumerate(lines, start=2):
            if not row.strip():
                if idx == len(lines) + 1:
                    continue
                else:
                    invalid_lines.append(str(idx))
            else:
                line_length = len(row.split("\t"))
                if line_length != num_of_columns:
                    invalid_lines.append(str(idx))
                else:
                    valid_lines.append(str(idx))
        return invalid_lines, valid_lines

    @staticmethod
    def verify_ref_data_mapping_file_structure(map_file: io.TextIOBase):
        """Helper method to validate the structure of a mapping file.

        Args:
            map_file (io.TextIOBase): The mapping file to validate

        Raises:
            TransformationProcessError: If the mapping file has rows with different number of columns

        Returns:
            None
        """  # noqa: E501
        current_pos = map_file.tell()
        try:
            map_file.seek(0)
            num_of_columns = len(map_file.readline().split("\t"))
            lines = map_file.readlines()
            invalid_lines, valid_lines = MigrationTaskBase.validate_ref_data_mapping_lines(
                lines, num_of_columns
            )
            if invalid_lines:
                raise TransformationProcessError(
                    "",
                    (
                        f"Mapping file {map_file.name} has rows with different number "
                        f"of columns ({'Row' if len(invalid_lines) == 1 else 'Rows'} "
                        f"{', '.join(invalid_lines)})"
                    ),
                )
            if not valid_lines:
                raise TransformationProcessError("", f"Map has no rows: {map_file.name}")
        finally:
            map_file.seek(current_pos)

    @staticmethod
    def load_ref_data_mapping_file(
        folio_property_name: str,
        map_file_path: Path,
        folio_keys,
        required: bool = True,
    ):
        """Helper method to load a reference data mapping file.

        Args:
            folio_property_name (str): The name of the property in FOLIO
            map_file_path (Path): The path to the mapping file
            folio_keys (list): A list of FOLIO keys
            required (bool): Whether the property is required or not
        """
        if (
            folio_property_name in folio_keys
            or required
            or folio_property_name.startswith("statisticalCodeIds")
            or folio_property_name.startswith("locationMap")
            or folio_property_name.startswith("fundsMap")
            or folio_property_name.startswith("fundsExpenseClassMap")
            or folio_property_name.startswith("organizationsMap")
            or folio_property_name.startswith("materialTypeMap")
            or folio_property_name.endswith(".holdingsNoteTypeId")
            or folio_property_name.endswith(".itemNoteTypeId")
            or folio_property_name.endswith(".instanceNoteTypeId")
            or folio_property_name.endswith(".identifierTypeId")
            or folio_property_name.endswith(".contributorNameTypeId")
        ) and map_file_path.is_file():
            try:
                with open(map_file_path) as map_file:
                    # Validate the structure of the mapping file
                    MigrationTaskBase.verify_ref_data_mapping_file_structure(map_file)
                    ref_data_map = list(csv.DictReader(map_file, dialect="tsv"))
                    logger.info(
                        "Found %s rows in %s map",
                        len(ref_data_map),
                        folio_property_name,
                    )
                    if not any(ref_data_map[0].keys()):
                        raise TransformationProcessError(
                            "",
                            (
                                f"{folio_property_name} not mapped in legacy->folio mapping file "
                                f"({map_file_path}). Did you map this field, "
                                "but forgot to add a mapping file?"
                            ),
                        )
                    logger.info(
                        "%s will be used for determining %s",
                        ", ".join(ref_data_map[0].keys()),
                        folio_property_name,
                    )
                    capture_reference_file(folio_property_name, map_file_path, ref_data_map)
                    return ReferenceRows(ref_data_map, folio_property_name)
            except Exception as exception:
                raise exception

        else:
            logger.info("No mapping setup for %s", folio_property_name)
            logger.info("%s will have default mapping if any ", folio_property_name)
            logger.info(
                "Add a file named %s and add the field to the field mapping json file.",
                map_file_path,
            )
            return None

    def _init_service_point_mapping(self, task_configuration):
        """Initialize the service point mapping from an optional TSV file.

        Args:
            task_configuration: Task configuration with service_point_map_file_name attribute.
        """
        self.service_point_mapping: RefDataMapping | None = None
        if task_configuration.service_point_map_file_name:
            service_point_map = self.load_ref_data_mapping_file(
                "servicePointId",
                self.folder_structure.mapping_files_folder
                / task_configuration.service_point_map_file_name,
                ["servicePointId"],
                False,
            )
            if service_point_map:
                self.service_point_mapping = RefDataMapping(
                    self.folio_client,
                    "/service-points",
                    "servicepoints",
                    service_point_map,
                    "code",
                    "ServicePointMapping",
                )

    def _validate_fallback_service_point(self, fallback_service_point_id: str):
        """Validate that the fallback service point exists in FOLIO.

        Args:
            fallback_service_point_id (str): The fallback service point ID (UUID or code).

        Raises:
            SystemExit: If fallback service point is not found in FOLIO.
        """
        if not fallback_service_point_id or not fallback_service_point_id.strip():
            logger.info("No fallback service point configured")
            return

        try:
            logger.info(f"Validating fallback service point: {fallback_service_point_id}")

            service_point_ids = {sp["id"] for sp in self.folio_client.service_points}
            service_points_by_code = {
                sp["code"]: sp["id"] for sp in self.folio_client.service_points if sp.get("code")
            }

            if (
                fallback_service_point_id not in service_point_ids
                and fallback_service_point_id not in service_points_by_code
            ):
                logger.critical(
                    "Fallback service point '%s' does not exist in FOLIO",
                    fallback_service_point_id,
                )
                logger.critical(
                    "Task initialization failed. Please verify fallback service point."
                )
                sys.exit(1)

            logger.info(
                f"Successfully validated fallback service point: {fallback_service_point_id}"
            )

        except Exception as e:
            logger.exception("Error validating fallback service point: %s", e)
            logger.critical(
                "Task initialization failed due to fallback service point validation error"
            )
            sys.exit(1)

    def _pre_validate_service_points(self, records, service_point_attr: str):
        """Validate service point values exist in FOLIO and resolve codes to UUIDs.

        Args:
            records: List of legacy record objects.
            service_point_attr: Attribute name on each record holding the service point value.
        """
        if not records:
            return

        service_point_values = {
            getattr(r, service_point_attr) for r in records if getattr(r, service_point_attr, None)
        }
        logger.info(f"Validating {len(service_point_values)} unique service point values")

        service_point_ids = {sp["id"] for sp in self.folio_client.service_points}
        service_points_by_code = {
            sp["code"]: sp["id"] for sp in self.folio_client.service_points if sp.get("code")
        }

        missing = [
            v
            for v in service_point_values
            if v not in service_point_ids and v not in service_points_by_code
        ]
        if missing:
            missing_uuids = [v for v in missing if is_uuid(v)]
            missing_codes = [v for v in missing if not is_uuid(v)]
            if missing_uuids:
                logger.critical("Service point UUIDs not found in FOLIO: %s", missing_uuids)
            if missing_codes:
                logger.critical("Service point codes not found in FOLIO: %s", missing_codes)
            sys.exit(1)

        for record in records:
            val = getattr(record, service_point_attr, None)
            if val and val in service_points_by_code:
                setattr(record, service_point_attr, service_points_by_code[val])


class MarcTaskConfigurationBase(task_configuration.AbstractTaskConfiguration):
    """Base class for MARC task configurations.

    Attributes:
        files (List[library_configuration.FileDefinition]):
            List of MARC21 files to be processed.

        create_source_records (bool):
            Controls whether or not to retain the MARC records in Source Record Storage.
            Default is False, meaning MARC records will not be retained.

        hrid_handling (library_configuration.HridHandling):
            Determines how HRIDs are handled.
            - 'default': FOLIO generates HRIDs and moves existing 001 fields into a 035 field, concatenated with the 003 field.
            - 'preserve001': Keeps the 001 fields in place and uses them as HRIDs.
            Default is 'default'.

        deactivate035_from001 (bool):
            Disables the default FOLIO functionality of moving the previous 001 field into a 035 field, prefixed with the value from 003.
            Default is False, meaning the functionality remains active.
    """  # noqa: E501

    files: Annotated[
        List[library_configuration.FileDefinition],
        Field(
            title="Source files",
            description=("List of MARC21 files with bibliographic records."),
        ),
    ]
    create_source_records: Annotated[
        bool,
        Field(
            title="Create source records",
            description=(
                "Controls whether or not to retain the MARC records in Source Record Storage."
            ),
        ),
    ] = False
    hrid_handling: Annotated[
        library_configuration.HridHandling,
        Field(
            title="HRID Handling",
            description=(
                "Setting to default will make FOLIO generate HRIDs and move the existing "
                "001:s into a 035, concatenated with the 003. Choosing preserve001 means "
                "the 001:s will remain in place, and that they will also become the HRIDs"
            ),
        ),
    ] = library_configuration.HridHandling.default
    deactivate035_from001: Annotated[
        bool,
        Field(
            title="Create 035 from 001 and 003",
            description=(
                "This deactivates the FOLIO default functionality of moving the previous 001 "
                "into a 035, prefixed with the value from 003"
            ),
        ),
    ] = False
    statistical_codes_map_file_name: Annotated[
        Optional[str],
        Field(
            title="Statistical code map file name",
            description=(
                "Path to the file containing the mapping of statistical codes. "
                "The file should be in TSV format with legacy_stat_code and folio_code columns."
            ),
        ),
    ] = ""
    statistical_code_mapping_fields: Annotated[
        List[str],
        Field(
            title="Statistical code mapping fields",
            description=(
                "List of fields + subfields to be used for mapping statistical codes. "
                'Subfields should be delimited by a "$" (eg. 907$a). Single repeating subfields '
                "will be treated as unique values. Multiple subfields will be concatenated "
                "together with a space."
            ),
        ),
    ] = []
    marc_record_preprocessors: Annotated[
        List[str],
        Field(
            title="MARC record preprocessors",
            description=(
                "List of preprocessor names to apply to each record before transformation. "
                "Preprocessors can modify MARC records before they are mapped to FOLIO."
            ),
        ),
    ] = DEFAULT_MARC_RECORD_PREPROCESSORS
    preprocessors_args: Annotated[
        Dict[str, Dict] | str,
        Field(
            title="Preprocessor arguments",
            description=(
                "Dictionary of arguments to pass to the MARC record preprocessors. "
                "Keys are preprocessor names, values are dicts of arguments. A string value "
                "is interpreted as a JSON file name in the mapping_files folder."
            ),
        ),
    ] = {}


class ExcludeLevelFilter(logging.Filter):
    def __init__(self, level):
        """Initialize filter to exclude logs of a specific level.

        Args:
            level: Logging level to exclude.
        """
        super().__init__()
        self.level = level

    def filter(self, record):
        return record.levelno != self.level


class TaskNameFilter(logging.Filter):
    def __init__(self, task_configuration_name):
        """Initialize filter to add task name to log records.

        Args:
            task_configuration_name (str): Name of the task configuration to add to logs.
        """
        super().__init__()
        self.task_configuration_name = task_configuration_name

    def filter(self, record):
        record.task_configuration_name = self.task_configuration_name
        return True


class LevelFilter(logging.Filter):
    def __init__(self, level):
        """Initialize filter to include only logs of a specific level.

        Args:
            level: Logging level to include.
        """
        super().__init__()
        self.level = level

    def filter(self, record):
        return record.levelno == self.level


def _close_handler(handler: logging.Handler | None):
    if handler is None:
        return
    handler.flush()
    handler.close()
