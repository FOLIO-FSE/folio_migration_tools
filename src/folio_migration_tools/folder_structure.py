"""Folder structure management for migration tasks.

Defines the FolderStructure class that manages the standardized directory layout
for migration tasks. Creates and manages folders for source data, results, reports,
logs, and mapping files. Handles path generation and validation.
"""

import logging
import sys
import time
from pathlib import Path

from folio_uuid.folio_namespaces import FOLIONamespaces

logger = logging.getLogger(__name__)


class FolderStructure:
    def __init__(
        self,
        base_path: Path,
        object_type: FOLIONamespaces,
        migration_task_name: str,
        iteration_identifier: str,
        add_time_stamp_to_file_names: bool,
    ):
        """Initialize folder structure for a migration task iteration.

        Args:
            base_path (Path): Root folder for the migration.
            object_type (FOLIONamespaces): Type of FOLIO object being migrated.
            migration_task_name (str): Name of the migration task.
            iteration_identifier (str): Identifier for this migration iteration.
            add_time_stamp_to_file_names (bool): Whether to add timestamps to output files.
        """
        logger.info("Validating folder structure")

        self.object_type: FOLIONamespaces = object_type
        self.migration_task_name = migration_task_name
        self.add_time_stamp_to_file_names = add_time_stamp_to_file_names
        self.iteration_identifier = iteration_identifier
        self.base_folder = Path(base_path)
        # Ensure the base folder exists and is a directory. This differs from other folders, which
        # are created if missing.
        if not self.base_folder.is_dir():
            logger.critical("Base Folder Path is not a folder. Exiting.")
            sys.exit(1)

        # Basic folders
        self.mapping_files_folder = self.base_folder / "mapping_files"
        self.verify_folder(self.mapping_files_folder)
        gitignore = self.base_folder / ".gitignore"
        verify_git_ignore(gitignore)
        self.verify_folder(self.base_folder / "iterations")

        # Iteration-specific folders
        self.iteration_folder = self.base_folder / "iterations" / self.iteration_identifier
        self.verify_folder(self.iteration_folder)
        self.data_folder = self.iteration_folder / "source_data"
        self.verify_folder(self.data_folder)
        self.results_folder = self.iteration_folder / "results"
        self.verify_folder(self.results_folder)
        self.reports_folder = self.iteration_folder / "reports"
        self.verify_folder(self.reports_folder)

        # Raw migration reports directory
        self.raw_reports_folder = self.reports_folder / ".raw"
        self.verify_folder(self.raw_reports_folder)

    def log_folder_structure(self):
        logger.info("Mapping files folder is %s", self.mapping_files_folder)
        logger.info("Git ignore is set up correctly")
        logger.info("Base folder is %s", self.base_folder)
        logger.info("Reports and logs folder is %s", self.reports_folder)
        logger.info("Results folder is %s", self.results_folder)
        logger.info("Data folder is %s", self.data_folder)
        logger.info("Source records files folder is %s", self.legacy_records_folder)
        logger.info("Log file will be located at %s", self.transformation_log_path)
        logger.info("Extra data will be stored at%s", self.transformation_extra_data_path)
        logger.info("Data issue reports %s", self.data_issue_file_path)
        logger.info("Created objects will be stored at  %s", self.created_objects_path)
        logger.info("Migration report file will be saved at %s", self.migration_reports_file)

    def setup_migration_file_structure(self, source_file_type: str = ""):
        self.time_stamp = f"_{time.strftime('%Y%m%d-%H%M%S')}"
        self.time_str = self.time_stamp if self.add_time_stamp_to_file_names else ""
        self.file_template = f"{self.time_str}_{self.migration_task_name}"
        object_type_string = str(self.object_type.name).lower()
        if source_file_type:
            self.legacy_records_folder = self.data_folder / source_file_type
        elif self.object_type == FOLIONamespaces.other:
            self.legacy_records_folder = self.data_folder
        else:
            self.legacy_records_folder = self.data_folder / object_type_string
        self.verify_folder(self.legacy_records_folder)

        # Make sure the items are there if the Holdings processor is run
        if self.object_type == FOLIONamespaces.holdings:
            self.verify_folder(self.data_folder / str(FOLIONamespaces.items.name).lower())

        self.transformation_log_path = self.reports_folder / (
            f"log_{object_type_string}{self.file_template}.log"
        )

        self.failed_recs_path = (
            self.results_folder / f"failed_records{self.file_template}{self.time_stamp}.txt"
        )

        self.transformation_extra_data_path = (
            self.results_folder / f"extradata{self.file_template}.extradata"
        )

        self.data_issue_file_path = (
            self.reports_folder / f"data_issues_log{self.file_template}.tsv"
        )
        self.created_objects_path = (
            self.results_folder / f"folio_{object_type_string}{self.file_template}.json"
        )
        self.failed_records_decode_file = (
            self.results_folder / f"failed_records_decode{self.file_template}.mrc"
        )
        self.failed_records_transformation_file = (
            self.results_folder / f"failed_records_transformation{self.file_template}.mrc"
        )

        self.migration_reports_file = self.reports_folder / f"report{self.file_template}.md"

        self.migration_reports_raw_file = (
            self.raw_reports_folder / f"raw_report{self.file_template}.json"
        )

        self.task_raw_reports_folder = self.raw_reports_folder / self.migration_task_name
        self.verify_folder(self.task_raw_reports_folder)
        self.migration_report_db_path = (
            self.task_raw_reports_folder / f"migration{self.file_template}.sqlite"
        )

        self.srs_records_path = (
            self.results_folder / f"folio_srs_{object_type_string}{self.file_template}.json"
        )
        self.data_import_marc_path = (
            self.results_folder / f"folio_marc_{object_type_string}{self.file_template}.mrc"
        )
        self.organizations_id_map_path = (
            self.results_folder / f"{str(FOLIONamespaces.organizations.name).lower()}_id_map.json"
        )
        self.instance_id_map_path = (
            self.results_folder / f"{str(FOLIONamespaces.instances.name).lower()}_id_map.json"
        )

        self.holdings_id_map_path = (
            self.results_folder / f"{str(FOLIONamespaces.holdings.name).lower()}_id_map.json"
        )
        self.id_map_path = (
            self.results_folder / f"{str(self.object_type.name).lower()}_id_map.json"
        )
        self.boundwith_relationships_map_path = (
            self.results_folder / "boundwith_relationships_map.json"
        )
        # Mapping files
        self.material_type_map_path = self.mapping_files_folder / "material_types.tsv"
        self.loan_type_map_path = self.mapping_files_folder / "loan_types.tsv"
        self.temp_loan_type_map_path = self.mapping_files_folder / "temp_loan_types.tsv"
        self.statistical_codes_map_path = self.mapping_files_folder / "statcodes.tsv"
        self.item_statuses_map_path = self.mapping_files_folder / "item_statuses.tsv"
        self.item_note_type_map_path = self.mapping_files_folder / "item_note_types.tsv"
        self.holdings_note_type_map_path = self.mapping_files_folder / "holdings_note_types.tsv"

    def verify_folder(self, folder_path: Path):
        if folder_path.exists() and not folder_path.is_dir():
            logger.critical("Path exists but is not a directory: %s", folder_path)
            sys.exit(1)

        if not folder_path.exists():
            logger.info("Creating missing folder %s", folder_path)
            folder_path.mkdir(parents=True, exist_ok=True)
        else:
            logger.info("Located %s", folder_path)


def verify_git_ignore(gitignore: Path):
    with open(gitignore, "r+") as f:
        contents = f.read()
        if "reports/" not in contents:
            f.write("reports/\n")
        if "results/" not in contents:
            f.write("results/\n")
        if "archive/" not in contents:
            f.write("archive/\n")
        if "source_data/" not in contents:
            f.write("source_data/\n")
        if "*.data" not in contents:
            f.write("*.data\n")
    logger.info("Made sure there was a valid .gitignore file at %s", gitignore)
