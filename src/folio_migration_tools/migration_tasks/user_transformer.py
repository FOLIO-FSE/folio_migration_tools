"""User/patron records transformation task.

Transforms user/patron data from CSV files to FOLIO Users. Handles patron groups,
addresses, departments, and user permissions with validation and cleanup.
"""

import json
import logging
import sys
from typing import Annotated, Literal, Optional

from art import tprint
from folio_uuid.folio_namespaces import FOLIONamespaces
from pydantic import Field

from folio_migration_tools.custom_exceptions import (
    TransformationProcessError,
    TransformationRecordFailedError,
)
from folio_migration_tools.helper import Helper
from folio_migration_tools.report_store import capture_row, clear_after, record_outcome
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    LibraryConfiguration,
)
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.mapping_file_transformation.user_mapper import UserMapper
from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
from folio_migration_tools.task_configuration import AbstractTaskConfiguration

logger = logging.getLogger(__name__)


class UserTransformer(MigrationTaskBase):
    report_capture_legacy_records_default = False

    class TaskConfiguration(AbstractTaskConfiguration):
        """Task configuration for UserTransformer."""

        name: Annotated[
            str,
            Field(
                title="Migration task name",
                description=(
                    "Name of this migration task. The name is being used to call "
                    "the specific task, and to distinguish tasks of similar types"
                ),
            ),
        ]
        migration_task_type: Annotated[
            str,
            Field(
                title="Migration task type",
                description="The type of migration task you want to perform",
            ),
        ]
        group_map_path: Annotated[
            str,
            Field(
                title="Group map path",
                description="Define the path for group mapping",
            ),
        ]
        departments_map_path: Annotated[
            Optional[str],
            Field(
                title="Departments map path",
                description=(
                    "Define the path for departments mapping. Optional, by dfault is empty string"
                ),
            ),
        ] = ""
        use_group_map: Annotated[
            Optional[bool],
            Field(
                title="Use group map",
                description=("Specify whether to use group mapping. Optional, by default is True"),
            ),
        ] = True
        user_mapping_file_name: Annotated[
            str,
            Field(
                title="User mapping file name",
                description="Specify the user mapping file name",
            ),
        ]
        user_file: Annotated[
            FileDefinition,
            Field(
                title="User file",
                description="Select the user data file",
            ),
        ]
        remove_id_and_request_preferences: Annotated[
            Optional[bool],
            Field(
                title="Remove ID and request preferences",
                description=(
                    "Specify whether to remove user ID and request preferences. "
                    "Optional, by default is False"
                ),
            ),
        ] = False
        remove_request_preferences: Annotated[
            Optional[bool],
            Field(
                title="Remove request preferences",
                description=(
                    "Specify whether to remove user request preferences. "
                    "Optional, by default is False"
                ),
            ),
        ] = False
        remove_username: Annotated[
            Optional[bool],
            Field(
                title="Remove username",
                description=(
                    "Specify whether to remove username. Resulting objects are not compatible with"
                    " the mod-user-import. Optional, by default is False"
                ),
            ),
        ] = False
        duplicate_value_action: Annotated[
            Literal["warn", "fail", "blank"],
            Field(
                title="Duplicate value action",
                description=(
                    "What to do with a user whose barcode, externalSystemId, username or one of"
                    " the custom fields in duplicateCheckCustomFieldRefIds repeats the value of"
                    " an earlier user (compared ignoring case and surrounding whitespace). In"
                    " every case the duplicate is logged as a data issue for both users."
                    " 'warn' keeps the values, 'blank' removes the repeated values from the later"
                    " user, and 'fail' fails the later user. Optional, by default is 'warn'"
                ),
            ),
        ] = "warn"
        duplicate_check_custom_field_ref_ids: Annotated[
            list[str],
            Field(
                title="Custom fields to check for duplicates",
                description=(
                    "The refIds of custom fields (the last part of a customFields.<refId> field"
                    " in the user mapping file) that get the same duplicate check as barcode,"
                    " externalSystemId and username. Each must be mapped. Optional, by default"
                    " is an empty list"
                ),
            ),
        ] = []

    @staticmethod
    def get_object_type() -> FOLIONamespaces:
        return FOLIONamespaces.users

    def __init__(
        self,
        task_config: TaskConfiguration,
        library_config: LibraryConfiguration,
        folio_client,
        use_logging: bool = True,
    ):
        """Initialize UserTransformer for user record transformations.

        Args:
            task_config (TaskConfiguration): Users transformation configuration.
            library_config (LibraryConfiguration): Library configuration.
            folio_client: FOLIO API client.
            use_logging (bool): Whether to set up task logging.
        """
        super().__init__(library_config, task_config, folio_client, use_logging)
        self.task_config = task_config
        self.task_configuration = self.task_config
        self.total_records = 0

        self.user_map = self.setup_records_map(
            self.folder_structure.mapping_files_folder / self.task_config.user_mapping_file_name
        )
        self.folio_keys = []
        self.folio_keys = MappingFileMapperBase.get_mapped_folio_properties_from_map(self.user_map)
        # Properties
        self.failed_ids = []
        self.failed_objects = []
        if (
            self.folder_structure.mapping_files_folder / self.task_config.group_map_path
        ).is_file():
            group_mapping = self.load_ref_data_mapping_file(
                "patronGroup",
                self.folder_structure.mapping_files_folder / self.task_config.group_map_path,
                self.folio_keys,
            )
        else:
            logger.info(
                "%s not found. No patronGroup mapping will be performed",
                self.folder_structure.mapping_files_folder / self.task_config.group_map_path,
            )
            group_mapping = []

        if (
            self.folder_structure.mapping_files_folder / self.task_config.departments_map_path
        ).is_file():
            departments_mapping = self.load_ref_data_mapping_file(
                "departments",
                self.folder_structure.mapping_files_folder / self.task_config.departments_map_path,
                self.folio_keys,
            )
        else:
            logger.info(
                "%s not found. No departments mapping will be performed",
                self.folder_structure.mapping_files_folder / self.task_config.departments_map_path,
            )
            departments_mapping = []
        map_path = (
            self.folder_structure.mapping_files_folder / self.task_config.user_mapping_file_name
        )
        with open(map_path, encoding="utf8") as mapping_file:
            user_map = json.load(mapping_file)
            self.mapper = UserMapper(
                self.folio_client,
                task_config,
                library_config,
                user_map,
                departments_mapping,
                group_mapping,
            )

        logger.info("UserTransformer init done")

    async def do_work(self):
        logger.info("Starting....")
        source_path = (
            self.folder_structure.legacy_records_folder / self.task_config.user_file.file_name
        )

        try:
            with open(
                self.folder_structure.created_objects_path,
                "w+",
                encoding="utf-8",
            ) as results_file:
                with open(source_path, encoding="utf8") as object_file:
                    logger.info(f"processing {source_path}")
                    file_format = "tsv" if str(source_path).endswith(".tsv") else "csv"
                    for num_users, legacy_user in clear_after(
                        enumerate(self.mapper.get_users(object_file, file_format), start=1)
                    ):
                        capture_row(
                            num_users - 1, source_path, legacy_user, labels=[str(num_users)]
                        )
                        try:
                            if num_users == 1:
                                logger.info("First Legacy  user")
                                logger.info(json.dumps(legacy_user, indent=4))
                                print_email_warning()
                            folio_user, index_or_id = self.mapper.do_map(
                                legacy_user,
                                str(num_users),
                                FOLIONamespaces.users,
                            )
                            folio_user = self.mapper.perform_additional_mapping(
                                legacy_user, folio_user, index_or_id
                            )
                            self.clean_user(folio_user, index_or_id)
                            results_file.write(f"{json.dumps(folio_user)}\n")
                            record_outcome("created", str(folio_user.get("id") or "") or None)
                            if num_users == 1:
                                logger.info("## First FOLIO  user")
                                logger.info(json.dumps(folio_user, indent=4, sort_keys=True))
                            self.mapper.migration_report.add_general_statistics(
                                i18n_t("Successful user transformations")
                            )
                            if num_users % 1000 == 0:
                                logger.info(f"{num_users} users processed.")
                        except TransformationRecordFailedError as tre:
                            Helper.log_issue(
                                "USER-TRANSFORM-FAILED",
                                tre.index_or_id,
                                tre.data_value,
                                message=tre.message,
                            )
                            record_outcome("failed")
                            logger.exception(tre)
                        except TransformationProcessError as tpe:
                            logger.critical(tpe)
                            print(f"\n{tpe.message}: {tpe.data_value}")
                            print("\nHalting")
                            sys.exit(1)
                        except ValueError as ve:
                            logger.exception(ve)
                            raise ve
                        except Exception as ee:
                            logger.exception(ee)
                            logger.exception(num_users)
                            logger.exception(json.dumps(legacy_user))
                            self.mapper.migration_report.add_general_statistics(
                                i18n_t("Failed user transformations")
                            )
                            logger.exception(ee, exc_info=True)

                        self.total_records = num_users
        except FileNotFoundError as fn:
            logger.exception("File not found")
            print(f"\n{fn}")
            sys.exit(1)

    async def wrap_up(self):
        self.extradata_writer.flush()
        self.write_reports(
            i18n_t("Users transformation report"),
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

    @staticmethod
    def clean_user(folio_user, index_or_id):
        valid_addresses = remove_empty_addresses(folio_user)
        valid_addresses = remove_addresses_missing_type_id(valid_addresses, index_or_id)
        valid_addresses = remove_duplicate_address_types(valid_addresses, index_or_id)
        # Make sure the user has exactly one primary address
        if valid_addresses:
            primary_true = find_primary_addresses(valid_addresses)
            if len(primary_true) < 1:
                valid_addresses[0]["primaryAddress"] = True
            elif len(primary_true) > 1:
                Helper.log_issue("USER-ADDRESS-PRIMARY-MULTIPLE", index_or_id, primary_true)
                for pt in primary_true[1:]:
                    pt["primaryAddress"] = False
            folio_user["personal"]["addresses"] = valid_addresses


def print_email_warning():
    tprint("\nEMAILS?\n", space=2)


def remove_empty_addresses(folio_user):
    valid_addresses = []
    # Remove empty addresses
    if addresses := folio_user.get("personal", {}).pop("addresses", []):
        for address in addresses:
            address_fields = [
                x for x in address.keys() if x not in ["primaryAddress", "addressTypeId", "id"]
            ]
            if address_fields:
                valid_addresses.append(address)
    return valid_addresses


def normalize_address_type_id(address):
    address_type_id = address.get("addressTypeId")
    if isinstance(address_type_id, str):
        address_type_id = address_type_id.strip()
        return address_type_id if address_type_id else None
    return address_type_id


def remove_addresses_missing_type_id(addresses, index_or_id):
    addresses_with_type = []
    for address in addresses:
        normalized_type_id = normalize_address_type_id(address)
        if normalized_type_id is None:
            Helper.log_issue("USER-ADDRESS-TYPE-MISSING", index_or_id, address)
            continue
        address["addressTypeId"] = normalized_type_id
        addresses_with_type.append(address)
    return addresses_with_type


def remove_duplicate_address_types(addresses, index_or_id):
    seen_type_ids = {}
    deduplicated_addresses = []
    for address in addresses:
        address_type_id = address.get("addressTypeId")
        if address_type_id in seen_type_ids:
            Helper.log_issue(
                "USER-ADDRESS-TYPE-DUPLICATE",
                index_or_id,
                {
                    "addressTypeId": address_type_id,
                    "keptAddress": seen_type_ids[address_type_id],
                    "discardedAddress": address,
                },
            )
            continue
        seen_type_ids[address_type_id] = address
        deduplicated_addresses.append(address)
    return deduplicated_addresses


def find_primary_addresses(addresses):
    primary_true = []
    for address in addresses:
        if "primaryAddress" not in address:
            address["primaryAddress"] = False
        elif (
            isinstance(address["primaryAddress"], bool) and address["primaryAddress"] is True
        ) or (
            isinstance(address["primaryAddress"], str)
            and address["primaryAddress"].lower() == "true"
        ):
            primary_true.append(address)
        else:
            address["primaryAddress"] = False
    return primary_true
