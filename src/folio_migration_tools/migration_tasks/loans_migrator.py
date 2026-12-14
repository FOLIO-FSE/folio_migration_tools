"""Open loans migration task.

Migrates open/active circulation loans from legacy ILS to FOLIO. Validates patron
and item barcodes, handles loan policies, and maintains due dates and renewal counts.
"""

import copy
import csv
import json
import logging
import sys
import time
from collections.abc import AsyncGenerator
from datetime import datetime, timedelta
from typing import Annotated, List, Literal, Optional
from zoneinfo import ZoneInfo

import httpx
from art import tprint
from dateutil import parser as du_parser
from folio_uuid.folio_namespaces import FOLIONamespaces
from pydantic import Field

from folio_migration_tools.circulation_helper import CirculationHelper
from folio_migration_tools.circulation_prevalidation import (
    load_patron_identifiers,
    ids_by_barcode,
    validate_item_barcodes,
    validate_patron_barcodes,
)
from folio_migration_tools.custom_exceptions import TransformationRecordFailedError
from folio_migration_tools.helper import Helper
from folio_migration_tools.report_store import capture_row, clear_after, clear_current_record
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.library_configuration import (
    FileDefinition,
    LibraryConfiguration,
)
from folio_migration_tools.mapping_file_transformation.mapping_file_mapper_base import (
    MappingFileMapperBase,
)
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.migration_tasks.migration_task_base import MigrationTaskBase
from folio_migration_tools.task_configuration import AbstractTaskConfiguration
from folio_migration_tools.transaction_migration.legacy_loan import LegacyLoan
from folio_migration_tools.transaction_migration.transaction_result import (
    TransactionResult,
)
from folio_migration_tools.utils import cql_quote

logger = logging.getLogger(__name__)

FOLLOWUP_COLUMNS = ["item_barcode", "patron_barcode", "loan_id", "followup_type", "detail"]


def _error_message(resp: httpx.Response) -> str:
    """Return the first FOLIO error message in a response, or the raw body if there is none."""
    try:
        return json.loads(resp.text)["errors"][0]["message"]
    except (ValueError, KeyError, IndexError, TypeError):
        return resp.text[:500]


class LoansMigrator(MigrationTaskBase):
    report_capture_legacy_records_default = False

    class TaskConfiguration(AbstractTaskConfiguration):
        """Task configuration for LoansMigrator."""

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
                description="The type of the migration task.",
            ),
        ]
        open_loans_files: Annotated[
            List[FileDefinition],
            Field(
                title="Open loans files",
                description="List of files containing open loan data.",
            ),
        ]
        fallback_service_point_id: Annotated[
            str,
            Field(
                title="Fallback service point ID",
                description="Identifier of the fallback service point (UUID or code).",
                min_length=1,
            ),
        ]
        starting_row: Annotated[
            int,
            Field(
                title="Starting row",
                description=("The starting row for data processing. By default is 1."),
            ),
        ] = 1
        item_files: Annotated[
            List[FileDefinition],
            Field(
                title="Item files",
                description=("List of files containing item data. By default is empty list."),
            ),
        ] = []
        patron_files: Annotated[
            List[FileDefinition],
            Field(
                title="Patron files",
                description=("List of files containing patron data. By default is empty list."),
            ),
        ] = []
        skip_barcode_prevalidation: Annotated[
            bool,
            Field(
                title="Skip barcode pre-validation",
                description=(
                    "Skip pre-validation of patron and item barcodes against FOLIO. "
                    "By default, barcodes are validated before loan migration."
                ),
            ),
        ] = False
        service_point_map_file_name: Annotated[
            Optional[str],
            Field(
                title="Service point map file name",
                description=(
                    "Optional file name for service point mapping. Maps legacy service point "
                    "codes to FOLIO service point codes."
                ),
            ),
        ] = ""
        allow_due_date_before_out_date: Annotated[
            bool,
            Field(
                title="Allow due date before out date",
                description=(
                    "Do not reject loans whose due_date is earlier than their out_date. The "
                    "legacy dates are loaded as given. Use this when the legacy data "
                    "legitimately contains such loans. Leave off to catch date and timezone "
                    "mangling in the source data. Loans with missing dates are always rejected."
                ),
            ),
        ] = False

    @staticmethod
    def get_object_type() -> FOLIONamespaces:
        return FOLIONamespaces.loans

    def __init__(
        self,
        task_configuration: TaskConfiguration,
        library_config: LibraryConfiguration,
        folio_client,
    ):
        """Initialize LoansMigrator for migrating circulation loans.

        Args:
            task_configuration (TaskConfiguration): Loans migration configuration.
            library_config (LibraryConfiguration): Library configuration.
            folio_client: FOLIO API client.
        """
        csv.register_dialect("tsv", delimiter="\t")
        self.patron_item_combos: set = set()
        self.t0 = time.time()
        self.num_duplicate_loans = 0
        self.skipped_since_already_added = 0
        self.processed_items: set = set()
        self.failed: dict = {}
        self.failed_and_not_dupe: dict = {}
        self.followups: List[dict] = []
        self.migration_report = MigrationReport()
        self.valid_legacy_loans: List[LegacyLoan] = []
        self.task_configuration: LoansMigrator.TaskConfiguration
        super().__init__(library_config, task_configuration, folio_client)
        self.circulation_helper = CirculationHelper(
            self.folio_client,
            task_configuration.fallback_service_point_id,
            self.migration_report,
        )
        self._init_service_point_mapping(task_configuration)
        # Pre-validate fallback service point during initialization
        self._validate_fallback_service_point(task_configuration.fallback_service_point_id)
        logger.info("Check that SMTP is disabled before migrating loans")
        self.check_smtp_config()
        logger.info("Proceeding with loans migration")
        logger.info("Attempting to retrieve tenant timezone configuration...")
        tenant_locale_endpoint = (
            "/configurations/entries?query=(module==ORG%20and%20configName==localeSettings)"
        )
        self.get_tenant_timezone(tenant_locale_endpoint)

        self.tenant_timezone = ZoneInfo(self.tenant_timezone_str)
        self.semi_valid_legacy_loans = []
        self.patron_identifiers = load_patron_identifiers(self.folio_client)
        for file_def in task_configuration.open_loans_files:
            loans_file_path = self.folder_structure.legacy_records_folder / file_def.file_name
            with open(loans_file_path, "r", encoding="utf-8") as loans_file:
                total_rows, empty_rows, reader = MappingFileMapperBase._get_delimited_file_reader(
                    loans_file, loans_file_path
                )
                logger.info("Source data file contains %d rows", total_rows)
                logger.info("Source data file contains %d empty rows", empty_rows)
                self.migration_report.set(
                    "GeneralStatistics",
                    i18n_t("Total rows in %{file_name}", file_name=loans_file_path.name),
                    total_rows,
                )
                self.migration_report.set(
                    "GeneralStatistics",
                    i18n_t("Empty rows in %{file_name}", file_name=loans_file_path.name),
                    empty_rows,
                )
                self.semi_valid_legacy_loans.extend(
                    self.load_and_validate_legacy_loans(
                        reader,
                        file_def.service_point_id or task_configuration.fallback_service_point_id,
                        file_def.file_name,
                    )
                )

                logger.info(
                    "Loaded and validated %s loans in file from %s",
                    len(self.semi_valid_legacy_loans),
                    file_def.file_name,
                )
        logger.info("Loaded and validated %s loans in total", len(self.semi_valid_legacy_loans))
        logger.info("Starting row number is %s", task_configuration.starting_row)
        logger.info("Init completed")

    def get_tenant_timezone(self, tenant_locale_endpoint):
        try:
            locale_config = self.folio_client.folio_get_single_object(tenant_locale_endpoint)
            configs = locale_config.get("configs", [{}]) if locale_config else [{}]
            self.tenant_timezone_str = json.loads(configs[0]["value"])["timezone"]
            logger.info("Tenant timezone is: %s", self.tenant_timezone_str)
        except Exception:
            logger.info('Tenant locale settings not available. Using "UTC".')
            self.tenant_timezone_str = "UTC"

    def check_smtp_config(self):
        try:
            smtp_config = self.folio_client.folio_get_single_object("/smtp-configuration") or {}
            smtp_config = smtp_config.get("smtpConfigurations", [])[0]
            smtp_config_disabled = "disabled" in smtp_config["host"].lower()
        except IndexError:
            smtp_config_disabled = True
        print_smtp_warning()
        if not smtp_config_disabled:
            logger.warning("SMTP connection not disabled...")
            for i in range(10, 0, -1):
                sys.stdout.write("Pausing for {:02d} seconds. Press Ctrl+C to exit...\r".format(i))
                time.sleep(1)
        else:
            logger.info("SMTP connection is disabled...")

    async def _pre_validate_barcodes(self):
        if self.task_configuration.skip_barcode_prevalidation:
            logger.info("Barcode pre-validation is disabled by configuration. Skipping.")
            self.valid_legacy_loans = self.semi_valid_legacy_loans
        else:
            logger.info(
                "Performing barcode pre-validation for %s legacy loans...",
                len(self.semi_valid_legacy_loans),
            )
            self.valid_legacy_loans = []
            async for loan in self.check_barcodes():
                self.valid_legacy_loans.append(loan)
            logger.info(
                "Loaded and validated %s loans against barcodes",
                len(self.valid_legacy_loans),
            )

    async def do_work(self):
        self._pre_validate_service_points(self.semi_valid_legacy_loans, "service_point_id")
        await self._pre_validate_barcodes()
        with self.folio_client.get_folio_http_client() as self.http_client:
            logger.info("Starting")
            starting_index = (
                self.task_configuration.starting_row - 1
                if self.task_configuration.starting_row > 0
                else 0
            )
            if self.task_configuration.starting_row > 1:
                logger.info(f"Skipping {(starting_index)} records")
            for num_loans, legacy_loan in clear_after(
                enumerate(self.valid_legacy_loans[starting_index:], start=1)
            ):
                t0_migration = time.time()
                capture_row(
                    legacy_loan.row,
                    legacy_loan.source_file or "loans file",
                    legacy_loan.legacy_loan_dict,
                    kind="file_index",
                )
                self.migration_report.add_general_statistics(
                    i18n_t("Processed pre-validated loans")
                )
                try:
                    self.checkout_single_loan(legacy_loan)
                except TransformationRecordFailedError as ee:
                    logger.exception(
                        f"Transformation failed in row {num_loans}  "
                        f"Item barcode: {legacy_loan.item_barcode} "
                        f"Patron barcode: {legacy_loan.patron_barcode}"
                    )
                    ee.log_it()
                except Exception as ee:
                    logger.exception(
                        f"Error in row {num_loans}  Item barcode: {legacy_loan.item_barcode} "
                        f"Patron barcode: {legacy_loan.patron_barcode} {ee}"
                    )
                if num_loans % 25 == 0:
                    logger.info(f"{timings(self.t0, t0_migration, num_loans)} {num_loans}")
            clear_current_record()

    def checkout_single_loan(self, legacy_loan: LegacyLoan):
        """Checks a legacy loan out. Retries once if it fails.

        Args:
            legacy_loan (LegacyLoan): The Legacy loan
        """
        res_checkout = self.circulation_helper.check_out_by_barcode(legacy_loan)

        if res_checkout.was_successful:
            self.migration_report.add("Details", i18n_t("Checked out on first try"))
            self.migration_report.add_general_statistics(i18n_t("Successfully checked out"))
            self.apply_post_checkout_updates(legacy_loan, res_checkout)
            self.set_new_status(legacy_loan, res_checkout)
        elif res_checkout.should_be_retried:
            self.migration_report.add(
                "Details",
                i18n_t("First attempt failed") + f": {res_checkout.migration_report_message}",
            )
            logger.info(f"First checkout failed, retrying: {res_checkout.error_message}")
            res_checkout2 = self.handle_checkout_failure(legacy_loan, res_checkout)
            if res_checkout2.was_successful and res_checkout2.folio_loan:
                self.migration_report.add("Details", i18n_t("Checked out on second try"))
                self.migration_report.add_general_statistics(i18n_t("Successfully checked out"))
                logger.info("Checked out on second try")
                self.apply_post_checkout_updates(legacy_loan, res_checkout2)
                self.set_new_status(legacy_loan, res_checkout2)
            elif legacy_loan.item_barcode not in self.failed:
                if res_checkout2.error_message == "Aged to lost and checked out":
                    self.migration_report.add(
                        "Details",
                        i18n_t("Second failure") + f": {res_checkout2.migration_report_message}",
                    )
                    logger.error(
                        f"{res_checkout2.error_message}. Item barcode: {legacy_loan.item_barcode}"
                    )
                else:
                    self.failed[legacy_loan.item_barcode] = legacy_loan
                    self.migration_report.add_general_statistics(i18n_t("Failed loans"))
                    logger.error("Failed on second try: %s", res_checkout2.error_message)
                    self.migration_report.add(
                        "Details",
                        i18n_t("Second failure") + f": {res_checkout2.migration_report_message}",
                    )
                    raise TransformationRecordFailedError(
                        f"Row {legacy_loan.row}",
                        data_value=json.dumps(legacy_loan.to_dict()),
                        code="LOAN-CHECKOUT-FAILED-SECOND-TRY",
                    )
        elif not res_checkout.should_be_retried:
            logger.error("Failed first time. No retries: %s", res_checkout.error_message)
            self.migration_report.add_general_statistics(i18n_t("Failed loans"))
            self.migration_report.add(
                "Details",
                i18n_t("Failed 1st time. No retries")
                + f": {res_checkout.migration_report_message}",
            )
            self.failed[legacy_loan.item_barcode] = legacy_loan
            raise TransformationRecordFailedError(
                f"Row {legacy_loan.row}",
                data_value=json.dumps(legacy_loan.to_dict()),
                code="LOAN-CHECKOUT-FAILED",
            )

    def set_new_status(self, legacy_loan: LegacyLoan, res_checkout: TransactionResult):
        """Updates checkout loans with their destination statuses.

        Args:
            legacy_loan (LegacyLoan): _description_
            res_checkout (TransactionResult): _description_
        """
        # set new statuses
        new_status = legacy_loan.next_item_status
        if new_status == "Declared lost":
            followup_type = "declare_lost"
            succeeded = self.declare_lost(res_checkout.folio_loan)
        elif new_status == "Claimed returned":
            followup_type = "claim_returned"
            succeeded = self.claim_returned(res_checkout.folio_loan)
        elif new_status not in ["Available", "", "Checked out"]:
            followup_type = "set_item_status"
            succeeded = self.set_item_status(legacy_loan)
        else:
            return
        if not succeeded:
            self.migration_report.add_general_statistics(
                i18n_t("Checked out loans where the new item status could not be set")
            )
            self.add_followup(
                legacy_loan,
                followup_type,
                f"Loan is checked out but the item status could not be set to {new_status}",
                res_checkout.folio_loan,
            )

    def apply_post_checkout_updates(
        self, legacy_loan: LegacyLoan, res_checkout: TransactionResult
    ):
        """Updates the checked out loan with values that cannot be set at checkout.

        That is the renewal count, and the legacy dates for loans whose due date is before
        their out date.
        """
        if not legacy_loan.needs_post_checkout_update:
            return
        # Loans with renewals keep the renewal wording, even if their dates are also inverted,
        # so that the statistics stay comparable with earlier runs.
        if legacy_loan.renewal_count > 0:
            succeeded_stat = i18n_t("Updated renewal count for loan")
            failed_stat = i18n_t("Failed to update renewal count for loan")
        else:
            succeeded_stat = i18n_t("Updated dates for loan with due date before out date")
            failed_stat = i18n_t("Failed to update dates for loan with due date before out date")
        if self.update_open_loan(res_checkout.folio_loan, legacy_loan):
            self.migration_report.add_general_statistics(succeeded_stat)
            if legacy_loan.has_inverted_dates:
                self.migration_report.add(
                    "Details",
                    i18n_t("Applied legacy dates to loan with due date before out date"),
                )
        else:
            self.migration_report.add_general_statistics(failed_stat)
            self.add_followup(
                legacy_loan,
                "update_loan",
                f"Set renewalCount={legacy_loan.renewal_count}, "
                f"dueDate={legacy_loan.due_date}, loanDate={legacy_loan.out_date}",
                res_checkout.folio_loan,
            )

    def add_followup(
        self,
        legacy_loan: LegacyLoan,
        followup_type: str,
        detail: str,
        folio_loan: Optional[dict] = None,
    ):
        """Record a step that failed after the checkout itself, for manual follow-up.

        These loans are not added to the failed records file, since re-running them would
        create duplicate loans.
        """
        self.followups.append(
            {
                "item_barcode": legacy_loan.item_barcode,
                "patron_barcode": legacy_loan.patron_barcode,
                "loan_id": folio_loan.get("id", "") if isinstance(folio_loan, dict) else "",
                "followup_type": followup_type,
                "detail": detail,
            }
        )
        self.migration_report.add_general_statistics(i18n_t("Loan follow-up actions needed"))

    async def wrap_up(self):
        for k, v in self.failed.items():
            self.failed_and_not_dupe[k] = [v if isinstance(v, dict) else v.to_dict()]
        print(f"Wrapping up. Unique loans in failed:{len(self.failed_and_not_dupe)}")

        self.write_failed_loans_to_file()
        self.write_followups_to_file()

        self.write_reports(
            i18n_t("Loans migration report"),
            self.migration_report,
        )
        self.clean_out_empty_logs()

    def write_failed_loans_to_file(self):
        csv_columns = [
            "patron_barcode",
            "proxy_patron_barcode",
            "item_barcode",
            "due_date",
            "out_date",
            "next_item_status",
            "renewal_count",
            "service_point_id",
        ]
        with open(self.folder_structure.failed_recs_path, "w+") as failed_loans_file:
            writer = csv.DictWriter(failed_loans_file, fieldnames=csv_columns, dialect="tsv")
            writer.writeheader()
            for _k, failed_loan in self.failed_and_not_dupe.items():
                writer.writerow(failed_loan[0])

    def write_followups_to_file(self):
        if not self.followups:
            return
        followup_path = self.folder_structure.results_folder / (
            f"loans_needing_followup{self.folder_structure.file_template}"
            f"{self.folder_structure.time_stamp}.tsv"
        )
        with open(followup_path, "w", newline="", encoding="utf-8") as followup_file:
            writer = csv.DictWriter(followup_file, fieldnames=FOLLOWUP_COLUMNS, dialect="tsv")
            writer.writeheader()
            writer.writerows(self.followups)
        logger.warning(
            "%s follow-up actions are needed for checked out loans. See %s",
            len(self.followups),
            followup_path,
        )

    async def pre_validate_patron_barcodes_async(self, max_concurrent: int = 10):
        loan_barcodes = set()
        for loan in self.semi_valid_legacy_loans:
            if loan.patron_barcode:
                loan_barcodes.add(loan.patron_barcode)
            if loan.proxy_patron_barcode:
                loan_barcodes.add(loan.proxy_patron_barcode)
        # Check-out can only reference patrons by barcode, so the FOLIO user must have one.
        self.valid_patron_map = await validate_patron_barcodes(
            self.folio_client,
            loan_barcodes,
            self.patron_identifiers,
            require_barcode=True,
            max_concurrent=max_concurrent,
            legacy_ids=ids_by_barcode(
                (barcode, loan.row)
                for loan in self.semi_valid_legacy_loans
                for barcode in (loan.patron_barcode, loan.proxy_patron_barcode)
            ),
        )

    def pre_validate_item_barcodes(self, batch_size: int = 1000):
        """Pre-validates item barcodes by checking if they exist in FOLIO."""
        loan_barcodes = {
            loan.item_barcode for loan in self.semi_valid_legacy_loans if loan.item_barcode
        }
        self.valid_item_barcodes = validate_item_barcodes(
            self.folio_client,
            loan_barcodes,
            batch_size,
            legacy_ids=ids_by_barcode(
                (loan.item_barcode, loan.row) for loan in self.semi_valid_legacy_loans
            ),
        )

    async def check_barcodes(self) -> AsyncGenerator[LegacyLoan, None]:
        self.pre_validate_item_barcodes()
        await self.pre_validate_patron_barcodes_async()
        for loan in clear_after(self.semi_valid_legacy_loans):
            capture_row(
                loan.row,
                loan.source_file or "loans file",
                loan.legacy_loan_dict,
                kind="file_index",
            )
            has_item_barcode = loan.item_barcode in self.valid_item_barcodes
            has_patron_barcode = loan.patron_barcode in self.valid_patron_map
            has_proxy_barcode = True
            if loan.proxy_patron_barcode:
                has_proxy_barcode = loan.proxy_patron_barcode in self.valid_patron_map
            if has_item_barcode and has_patron_barcode and has_proxy_barcode:
                self.migration_report.add_general_statistics(
                    i18n_t("Loans verified against migrated user and item")
                )
                loan.patron_barcode = self.valid_patron_map.get(
                    loan.patron_barcode, loan.patron_barcode
                )
                if loan.proxy_patron_barcode:
                    loan.proxy_patron_barcode = self.valid_patron_map.get(
                        loan.proxy_patron_barcode, loan.proxy_patron_barcode
                    )
                yield loan
            else:
                # Add this loan to failed loans for later correction and re-run.
                self.failed[loan.item_barcode] = loan
                self.migration_report.add_general_statistics(i18n_t("Failed loans"))
                self.migration_report.add(
                    "DiscardedLoans",
                    i18n_t("Loans discarded. Had migrated item barcode")
                    + f": {has_item_barcode}. "
                    + i18n_t("Had migrated user barcode")
                    + f": {has_patron_barcode}. "
                    + i18n_t("Had migrated proxy barcode")
                    + f": {has_proxy_barcode}",
                )
        clear_current_record()

    def load_and_validate_legacy_loans(
        self, loans_reader, service_point_id: str, source_file: str = ""
    ) -> list:
        results = []
        num_bad = 0
        logger.info("Validating legacy loans in file...")
        for legacy_loan_count, legacy_loan_dict in clear_after(enumerate(loans_reader)):
            capture_row(
                legacy_loan_count, source_file or "loans file", legacy_loan_dict, kind="file_index"
            )
            try:
                legacy_loan = LegacyLoan(
                    legacy_loan_dict,
                    service_point_id,
                    self.migration_report,
                    self.tenant_timezone,
                    legacy_loan_count,
                    self.service_point_mapping,
                    self.task_configuration.allow_due_date_before_out_date,
                )
                legacy_loan.source_file = source_file
                if any(legacy_loan.errors):
                    num_bad += 1
                    self.migration_report.add_general_statistics(
                        i18n_t("Loans failed pre-validation")
                    )
                    self.migration_report.add_general_statistics(i18n_t("Failed loans"))
                    for error in legacy_loan.errors:
                        self.migration_report.add("DiscardedLoans", f"{error[0]} - {error[1]}")
                    # Add this loan to failed loans for later correction and re-run.
                    self.failed[legacy_loan.item_barcode or f"no_barcode_{legacy_loan_count}"] = (
                        legacy_loan
                    )
                else:
                    results.append(legacy_loan)
            except TransformationRecordFailedError as trfe:
                num_bad += 1
                self.migration_report.add_general_statistics(i18n_t("Loans failed pre-validation"))
                self.migration_report.add_general_statistics(i18n_t("Failed loans"))
                self.migration_report.add(
                    "DiscardedLoans",
                    i18n_t(trfe.message) + " - " + i18n_t("see data issues log"),
                )
                trfe.log_it()
                self.failed[
                    legacy_loan_dict.get("item_barcode", f"no_barcode_{legacy_loan_count}")
                ] = legacy_loan_dict
            except ValueError as ve:
                logger.exception(ve)
        clear_current_record()
        logger.info(
            f"Done validating {legacy_loan_count + 1} legacy loans out of which "
            f"{num_bad} where discarded."
        )
        if num_bad / (legacy_loan_count + 1) > 0.5:
            q = num_bad / (legacy_loan_count + 1)
            logger.error("%s percent of loans failed to validate.", (q * 100))
            self.migration_report.log_me()
            logger.critical("Halting...")
            sys.exit(1)
        return results

    def handle_checkout_failure(
        self, legacy_loan, folio_checkout: TransactionResult
    ) -> TransactionResult:
        """Determines what can be done about a previously failed transaction.

        Args:
            legacy_loan (_type_): The legacy loan
            folio_checkout (TransactionResult): The results from the prevous transaction

        Returns:
            TransactionResult: A modified TransactionResult based on the result from the
             handling
        """
        folio_checkout.should_be_retried = False
        if folio_checkout.error_message.startswith("HTTP "):
            return folio_checkout
        if folio_checkout.error_message.startswith(
            "No patron with barcode"
        ) or folio_checkout.error_message.startswith("Patron barcode already detected"):
            return folio_checkout
        elif folio_checkout.error_message.startswith("No item with barcode"):
            return folio_checkout
        elif folio_checkout.error_message.startswith(
            "Cannot check out item that already has an open loan"
        ):
            return self.handle_checked_out_item(legacy_loan)
        elif "Item is already checked out" in folio_checkout.error_message:
            return self.handle_checked_out_item(legacy_loan)
        elif "Aged to lost" in folio_checkout.error_message:
            return self.handle_lost_item(legacy_loan, "Aged to lost")
        elif "Declared lost" in folio_checkout.error_message:
            return self.handle_lost_item(legacy_loan, "Declared lost")
        elif folio_checkout.error_message.startswith("Cannot check out to inactive user"):
            return self.checkout_to_inactive_user(legacy_loan)
        elif (
            "has the item status Claimed returned and cannot be checked out"
            in folio_checkout.error_message
        ):
            return self.handle_claimed_returned_item(legacy_loan)
        else:
            self.migration_report.add(
                "Details",
                i18n_t("Other checkout failure") + f": {folio_checkout.error_message}",
            )
            # First failure. Add to list of failed loans
            if legacy_loan.item_barcode not in self.failed:
                self.failed[legacy_loan.item_barcode] = legacy_loan
            else:
                logger.info(
                    i18n_t("Loan already in failed.")
                    + " "
                    + i18n_t("item barcode")
                    + f": {legacy_loan.item_barcode}"
                    + i18n_t("Patron barcode")
                    + f": {legacy_loan.patron_barcode}",
                )
                self.failed_and_not_dupe[legacy_loan.item_barcode] = [
                    legacy_loan,
                    self.failed[legacy_loan.item_barcode],
                ]
                logger.info(
                    f"Duplicate loans (or failed twice) Item barcode: "
                    f"{legacy_loan.item_barcode} Patron barcode: {legacy_loan.patron_barcode}"
                )
                self.migration_report.add("Details", i18n_t("Duplicate loans (or failed twice)"))
                del self.failed[legacy_loan.item_barcode]
            return TransactionResult(False, False, "", "", "")

    def checkout_to_inactive_user(self, legacy_loan) -> TransactionResult:
        """Temporarily activates an inactive patron, checks out, and deactivates them again.

        A retried checkout that fails for another reason (e.g. the item status) is handled
        once more while the patron is still active. A retried checkout that fails because
        the patron is still inactive is final, so it cannot cause another
        activate/checkout/deactivate round.
        """
        logger.info("Cannot check out to inactive user. Activating and trying again")
        user = self.get_user_by_barcode(legacy_loan.patron_barcode)
        if not user:
            return TransactionResult(
                False,
                False,
                None,
                f"Could not fetch inactive user with barcode {legacy_loan.patron_barcode}",
                i18n_t("Could not fetch inactive user"),
            )
        original_expiration_date = user.get("expirationDate")
        user["expirationDate"] = datetime.isoformat(datetime.now() + timedelta(days=1))
        if not self.activate_user(user):
            return TransactionResult(
                False,
                False,
                None,
                "Failed to activate user",
                i18n_t("Failed to activate user"),
            )
        logger.debug("Successfully Activated user")
        res = None
        try:
            res = self.circulation_helper.check_out_by_barcode(legacy_loan)
            if res.should_be_retried and not res.error_message.startswith(
                "Cannot check out to inactive user"
            ):
                res = self.handle_checkout_failure(legacy_loan, res)
            res.should_be_retried = False
            self.migration_report.add("Details", res.migration_report_message)
        finally:
            if self.deactivate_user(user, original_expiration_date):
                logger.debug("Successfully Deactivated user again")
            else:
                detail = i18n_t(
                    "User %{user_id} was activated for checkout and could not be deactivated. "
                    "Original expirationDate: %{expiration}",
                    user_id=user.get("id"),
                    expiration=original_expiration_date or "none",
                )
                Helper.log_issue(
                    "LOAN-USER-NOT-DEACTIVATED",
                    legacy_loan.patron_barcode,
                    user.get("id"),
                    user_id=user.get("id"),
                    expiration=original_expiration_date or "none",
                )
                self.add_followup(
                    legacy_loan,
                    "deactivate_user",
                    detail,
                    res.folio_loan if res else None,
                )
        self.migration_report.add("Details", i18n_t("Handled inactive users"))
        return res

    def checkout_with_item_temporarily_available(
        self, legacy_loan: LegacyLoan, item_status: str
    ) -> TransactionResult:
        """Sets the item to Available, checks it out, and sets next_item_status to item_status.

        If the item cannot be set to Available, no checkout is attempted. If the checkout
        fails, the item is set back to item_status.

        Args:
            legacy_loan (LegacyLoan): The legacy loan
            item_status (str): The FOLIO status the item had before it was made Available

        Returns:
            TransactionResult: The checkout result. Never retried.
        """
        logger.debug('Setting item %s to status "Available"', legacy_loan.item_barcode)
        legacy_loan.next_item_status = "Available"
        if not self.set_item_status(legacy_loan):
            legacy_loan.next_item_status = item_status
            return TransactionResult(
                False,
                False,
                None,
                f"Could not set item {legacy_loan.item_barcode} to Available before checkout",
                i18n_t("Could not set item status to Available before checkout"),
            )
        res_checkout = self.circulation_helper.check_out_by_barcode(legacy_loan)
        res_checkout.should_be_retried = False
        legacy_loan.next_item_status = item_status
        if not res_checkout.was_successful and not self.set_item_status(legacy_loan):
            self.add_followup(
                legacy_loan,
                "restore_item_status",
                f"Checkout failed after the item was set to Available. "
                f"Item status could not be set back to {item_status}",
            )
        return res_checkout

    def handle_checked_out_item(self, legacy_loan: LegacyLoan) -> TransactionResult:
        if self.circulation_helper.is_checked_out(legacy_loan):
            return TransactionResult(
                False,
                False,
                legacy_loan,
                f"Loan already exists for {legacy_loan.item_barcode}",
                i18n_t(
                    "Loan already exists for %{item_barcode}",
                    item_barcode=legacy_loan.item_barcode,
                ),
            )
        else:
            return self.checkout_with_item_temporarily_available(legacy_loan, "Checked out")

    def handle_lost_item(
        self,
        legacy_loan: LegacyLoan,
        lost_type: Literal["Aged to lost", "Declared lost"],
    ) -> TransactionResult:
        # lost_type is the FOLIO item status and is sent as is; only the report label is translated
        lost_type_label = (
            i18n_t("Aged to lost") if lost_type == "Aged to lost" else i18n_t("Declared lost")
        )
        if self.circulation_helper.is_checked_out(legacy_loan):
            return TransactionResult(
                False,
                False,
                legacy_loan,
                f"{lost_type} and checked out",
                i18n_t("%{lost_type} and checked out", lost_type=lost_type_label),
            )

        else:
            res_checkout = self.checkout_with_item_temporarily_available(legacy_loan, lost_type)
            if res_checkout.was_successful:
                # set_new_status restores Aged to lost, or declares the item lost
                if lost_type == "Aged to lost":
                    s = i18n_t(
                        "Successfully Checked out %{lost_type} item. Status will be put back.",
                        lost_type=lost_type_label,
                    )
                else:
                    s = i18n_t(
                        "Successfully Checked out %{lost_type} item. Item will be declared lost.",
                        lost_type=lost_type_label,
                    )
                logger.info(s)
                self.migration_report.add("Details", s)
            return res_checkout

    def handle_claimed_returned_item(self, legacy_loan: LegacyLoan):
        if self.circulation_helper.is_checked_out(legacy_loan):
            return TransactionResult(
                False,
                False,
                legacy_loan,
                "Claimed returned and checked out",
                i18n_t("Claimed returned and checked out"),
            )
        else:
            return self.checkout_with_item_temporarily_available(legacy_loan, "Claimed returned")

    def update_open_loan(self, folio_loan: dict, legacy_loan: LegacyLoan):
        due_date = du_parser.isoparse(str(legacy_loan.due_date))
        out_date = du_parser.isoparse(str(legacy_loan.out_date))
        renewal_count = legacy_loan.renewal_count
        loan_to_put = copy.deepcopy(folio_loan)
        del loan_to_put["metadata"]
        loan_to_put["dueDate"] = due_date.isoformat()
        loan_to_put["loanDate"] = out_date.isoformat()
        loan_to_put["renewalCount"] = renewal_count
        url = f"/circulation/loans/{loan_to_put['id']}"
        try:
            req = self.http_client.put(url, json=loan_to_put)
            if req.status_code == 422:
                error_message = _error_message(req)
                self.migration_report.add(
                    "Details",
                    i18n_t("Update open loan error") + f": {error_message} {req.status_code}",
                )
                logger.error(f"Update open loan error: {error_message} {req.status_code}")
                return False
            elif req.is_success:
                self.migration_report.add(
                    "Details",
                    i18n_t("Successfully updated open loan") + f" ({req.status_code})",
                )
                return True
            else:
                self.migration_report.add(
                    "Details",
                    i18n_t("Update open loan error http status") + f": {req.status_code}",
                )
                req.raise_for_status()
            return True
        except httpx.HTTPStatusError as exception:
            logger.exception(
                f"{exception.response.status_code} PUT FAILED Extend loan to "
                f"{loan_to_put['dueDate']}\t {url}\t{json.dumps(loan_to_put)}"
            )
            return False
        except httpx.RequestError:
            logger.exception(f"PUT FAILED Extend loan to {loan_to_put['dueDate']}\t {url}")
            return False

    def handle_previously_failed_loans(self, loan):
        if loan["item_id"] in self.failed:
            s = "Loan succeeded but failed previously. Removing from failed    "
            logger.info(s)
            del self.failed[loan["item_id"]]

    def declare_lost(self, folio_loan):
        declare_lost_url = f"/circulation/loans/{folio_loan['id']}/declare-item-lost"
        logger.debug(f"Declare lost url:{declare_lost_url}")
        due_date = du_parser.isoparse(folio_loan["dueDate"])
        data = {
            "declaredLostDateTime": datetime.isoformat(due_date + timedelta(days=1)),
            "comment": "Created at migration. Date is due date + 1 day",
            "servicePointId": self.task_configuration.fallback_service_point_id,
        }
        logger.debug(f"Declare lost data: {json.dumps(data, indent=4)}")
        if self.folio_put_post(declare_lost_url, data, "POST", i18n_t("Declare item as lost")):
            self.migration_report.add("Details", i18n_t("Successfully declared loan as lost"))
            return True
        logger.error(f"Unsuccessfully declared loan {folio_loan} as lost")
        self.migration_report.add("Details", i18n_t("Unsuccessfully declared loan as lost"))
        return False

    def claim_returned(self, folio_loan):
        claim_returned_url = f"/circulation/loans/{folio_loan['id']}/claim-item-returned"
        logger.debug(f"Claim returned url:{claim_returned_url}")
        due_date = du_parser.isoparse(folio_loan["dueDate"])
        data = {
            "itemClaimedReturnedDateTime": datetime.isoformat(due_date + timedelta(days=1)),
            "comment": "Created at migration. Date is due date + 1 day",
        }
        logger.debug(f"Claim returned data:\t{json.dumps(data)}")
        if self.folio_put_post(claim_returned_url, data, "POST", i18n_t("Claim item returned")):
            self.migration_report.add(
                "Details", i18n_t("Successfully declared loan as Claimed returned")
            )
            return True
        logger.error(f"Unsuccessfully declared loan {folio_loan} as Claimed returned")
        self.migration_report.add(
            "Details",
            i18n_t(
                "Unsuccessfully declared loan %{loan} as Claimed returned",
                loan=folio_loan,
            ),
        )
        return False

    def set_item_status(self, legacy_loan: LegacyLoan) -> bool:
        """Sets the FOLIO item's status to legacy_loan.next_item_status.

        Returns:
            bool: True if the item was updated. Callers decide what a failure means.
        """
        resp = None
        try:
            # Get Item by barcode, update status.
            resp = self.http_client.get(
                "/item-storage/items",
                params={"query": f'(barcode=="{legacy_loan.item_barcode}")'},
            )
            resp.raise_for_status()
            data = resp.json()
            folio_item = data["items"][0]
            folio_item["status"]["name"] = legacy_loan.next_item_status
            updated = self.update_item(folio_item)
        except (httpx.HTTPError, ValueError, KeyError, IndexError, TypeError) as ee:
            logger.exception(
                f"{resp.status_code if resp is not None else ''} when trying to set item "
                f"with barcode "
                f"{legacy_loan.item_barcode} to {legacy_loan.next_item_status} {ee}"
            )
            updated = False
        if updated:
            self.migration_report.add(
                "Details",
                i18n_t(
                    "Successfully set item status to %{status}",
                    status=legacy_loan.next_item_status,
                ),
            )
            logger.debug(
                f"Successfully set item with barcode "
                f"{legacy_loan.item_barcode} to {legacy_loan.next_item_status}"
            )
        else:
            logger.error(
                f"Error when setting item with barcode "
                f"{legacy_loan.item_barcode} to {legacy_loan.next_item_status}"
            )
            self.migration_report.add(
                "Details",
                i18n_t(
                    "Error setting item status to %{status}",
                    status=legacy_loan.next_item_status,
                ),
            )
        return updated

    def activate_user(self, user):
        user["active"] = True
        if not self.update_user(user):
            logger.error(f"Failed to activate user {user.get('id')}")
            self.migration_report.add("Details", i18n_t("Failed to activate user"))
            return False
        self.migration_report.add("Details", i18n_t("Successfully activated user"))
        return True

    def deactivate_user(self, user, expiration_date: Optional[str]):
        """Deactivates the user and restores expirationDate (removed when None)."""
        if expiration_date is None:
            user.pop("expirationDate", None)
        else:
            user["expirationDate"] = expiration_date
        user["active"] = False
        if not self.update_user(user):
            logger.error(f"Failed to deactivate user {user.get('id')}")
            self.migration_report.add("Details", i18n_t("Failed to deactivate user"))
            return False
        self.migration_report.add("Details", i18n_t("Successfully deactivated user"))
        return True

    def update_item(self, item):
        url = f"/item-storage/items/{item['id']}"
        return self.folio_put_post(url, item, "PUT", i18n_t("Update item"))

    def update_user(self, user):
        url = f"/users/{user['id']}"
        return self.folio_put_post(url, user, "PUT", i18n_t("Update user"))

    def get_user_by_barcode(self, barcode) -> Optional[dict]:
        try:
            query = f"(barcode=={cql_quote(barcode)})"
            resp = self.http_client.get("/users", params={"query": query})
            resp.raise_for_status()
            users = resp.json().get("users", [])
        except (httpx.HTTPError, ValueError) as ee:
            logger.exception(f"Error fetching user with barcode {barcode}: {ee}")
            return None
        if not users:
            logger.error(f"No user found with barcode {barcode}")
            return None
        return users[0]

    def folio_put_post(self, url, data_dict, verb, action_description=""):
        try:
            if verb == "PUT":
                resp = self.http_client.put(url, json=data_dict)
            elif verb == "POST":
                resp = self.http_client.post(url, json=data_dict)
            else:
                raise Exception("Bad verb")
            if resp.status_code == 422:
                error_message = _error_message(resp)
                logger.error(error_message)
                self.migration_report.add(
                    "Details",
                    i18n_t(
                        "%{action} error: %{message}",
                        action=action_description,
                        message=error_message,
                    ),
                )
                resp.raise_for_status()
            elif resp.is_success:
                self.migration_report.add(
                    "Details",
                    i18n_t("Successfully %{action}", action=action_description)
                    + f" ({resp.status_code})",
                )
            else:
                self.migration_report.add(
                    "Details",
                    i18n_t(
                        "%{action} error. http status: %{status}",
                        action=action_description,
                        status=resp.status_code,
                    ),
                )

                resp.raise_for_status()
            return True
        except httpx.HTTPStatusError as exception:
            logger.exception(f"{exception.response.status_code}. {verb} FAILED for {url}")
            return False
        except httpx.RequestError:
            logger.exception(f"{verb} FAILED for {url}")
            return False


def timings(t0, t0func, num_objects):
    avg = num_objects / (time.time() - t0)
    elapsed = time.time() - t0
    elapsed_func = time.time() - t0func
    return (
        f"Total objects: {num_objects}\tTotal elapsed: {elapsed:.2f}\t"
        f"Average per object: {avg:.2f}\tElapsed this time: {elapsed_func:.2f}"
    )


def print_smtp_warning():
    tprint("\nSMTP?\n", space=2)
