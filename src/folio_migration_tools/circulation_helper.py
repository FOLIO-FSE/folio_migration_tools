"""Helper utilities for circulation transactions migration.

Provides the CirculationHelper class with methods for validating and posting
circulation transactions (loans, requests). Handles patron and item lookups,
loan policy validation, and error handling for circulation operations.
"""

import copy
import json
import logging
import re
import time
from datetime import timedelta
from http import HTTPStatus
from typing import Set

from folioclient import (
    FolioClient,
    FolioClientError,
    FolioConnectionError,
    FolioInternalServerError,
    FolioServerError,
    FolioValidationError,
)

from folio_migration_tools.helper import Helper
from folio_migration_tools.i18n_cache import i18n_t
from folio_migration_tools.migration_report import MigrationReport
from folio_migration_tools.transaction_migration.legacy_loan import LegacyLoan
from folio_migration_tools.transaction_migration.legacy_request import LegacyRequest
from folio_migration_tools.transaction_migration.transaction_result import (
    TransactionResult,
)

logger = logging.getLogger(__name__)


date_time_format = "%Y-%m-%dT%H:%M:%S.%f+0000"


def request_error_messages(error: FolioValidationError) -> list[str]:
    """Return every error message from a failed request, with its error code if there is one.

    mod-circulation can report several problems in one 422 response (e.g. a blocked patron
    and an item that is already requested), so reading only the first error loses information.
    """
    body = FolioClient.handle_json_response(error.response)
    errors = body.get("errors") if isinstance(body, dict) else None
    messages = []
    for err in errors or []:
        message = err.get("message", "")
        code = err.get("code")
        messages.append(f"{message} [{code}]" if code else message)
    return messages or [str(error.message)]


class CirculationHelper:
    def __init__(
        self,
        folio_client: FolioClient,
        service_point_id,
        migration_report: MigrationReport,
    ):
        """Initialize CirculationHelper with FOLIO client and service point.

        Args:
            folio_client (FolioClient): FOLIO API client for circulation operations.
            service_point_id: ID of the service point for check-outs and check-ins.
            migration_report (MigrationReport): Report object for tracking statistics.
        """
        self.folio_client = folio_client
        self.service_point_id = service_point_id
        self.missing_patron_barcodes: Set[str] = set()
        self.missing_item_barcodes: Set[str] = set()
        self.migration_report: MigrationReport = migration_report

    def get_user_by_barcode(self, user_barcode):
        if user_barcode in self.missing_patron_barcodes:
            self.migration_report.add_general_statistics(
                i18n_t("Users already detected as missing")
            )
            logger.info("User is already detected as missing")
            return {}
        user_path = f"/users?query=barcode=={user_barcode}"
        try:
            users = self.folio_client.folio_get(user_path, "users")
            if any(users):
                return users[0]
            self.missing_patron_barcodes.add(user_barcode)
            return {}
        except Exception as ee:
            logger.exception(f"{ee} {user_path}")
            return {}

    def get_item_by_barcode(self, item_barcode):
        if item_barcode in self.missing_item_barcodes:
            self.migration_report.add_general_statistics(
                i18n_t("Items already detected as missing")
            )
            logger.info("Item is already detected as missing")
            return {}
        item_path = f"/item-storage/items?query=barcode=={item_barcode}"
        try:
            item = self.folio_client.folio_get(item_path, "items")
            if any(item):
                return item[0]
            self.missing_item_barcodes.add(item_barcode)
            return {}
        except Exception as ee:
            logger.exception(f"{ee} {item_path}")
            return {}

    def is_checked_out(self, legacy_loan: LegacyLoan) -> bool:
        """Makes a deeper check to find out if the loan is already checked out in FOLIO.

        Looks up the item id, and then searches Loan Storage for any open loans.
        If there are open loans, returns True. Else False.

        Args:
            legacy_loan (LegacyLoan): The legacy loan object to check.

        Returns:
            bool: True if the loan is already checked out, False otherwise.
        """
        if item := self.get_item_by_barcode(legacy_loan.item_barcode):
            if self.get_active_loan_by_item_id(item["id"]):
                return True
        return False

    def get_active_loan_by_item_id(self, item_id: str) -> dict:
        """Queries FOLIO for the first open loan.

        Args:
            item_id (str): the item ID. A uuid string.

        Returns:
            dict: The open loan, if found. Else an empty dictionary
        """
        loan_path = f'/loan-storage/loans?query=(itemId=="{item_id}")'
        try:
            loans = self.folio_client.folio_get(loan_path, "loans")
            return next((loan for loan in loans if loan["status"]["name"] == "Open"), {})
        except Exception as ee:
            logger.exception(f"{ee} {loan_path}")
            return {}

    def get_holding_by_uuid(self, holdings_uuid):
        holdings_path = f"/holdings-storage/holdings/{holdings_uuid}"
        try:
            return self.folio_client.folio_get_single_object(holdings_path)
        except Exception as ee:
            logger.exception(f"{ee} {holdings_path}")
            return {}

    def check_out_by_barcode(self, legacy_loan: LegacyLoan) -> TransactionResult:
        """Checks out a legacy loan using the Endpoint /circulation/check-out-by-barcode.

        Adds all possible overrides in order to make the transaction go through.

        Args:
            legacy_loan (LegacyLoan): The legacy loan object to check.

        Returns:
            TransactionResult: The result of the check-out transaction.
        """
        t0_function = time.time()
        # FOLIO refuses a checkout override with a due date that is not after the loan date.
        # Loans with inverted legacy dates get a placeholder due date here and their legacy
        # dates are set by a loan update after checkout.
        due_date = (
            legacy_loan.out_date + timedelta(days=1)
            if legacy_loan.has_inverted_dates
            else legacy_loan.due_date
        )
        data = {
            "itemBarcode": legacy_loan.item_barcode,
            "userBarcode": legacy_loan.patron_barcode,
            "loanDate": legacy_loan.out_date.isoformat(),
            "servicePointId": legacy_loan.service_point_id,
            "overrideBlocks": {
                "itemNotLoanableBlock": {"dueDate": due_date.isoformat()},
                "patronBlock": {},
                "itemLimitBlock": {},
                "comment": "Migrated from legacy system",
            },
        }
        if legacy_loan.proxy_patron_barcode:
            data.update({"proxyUserBarcode": legacy_loan.proxy_patron_barcode})
        path = "/circulation/check-out-by-barcode"
        try:
            if legacy_loan.patron_barcode in self.missing_patron_barcodes:
                error_message = i18n_t("Patron barcode already detected as missing")
                logger.error(
                    f"{error_message} Patron barcode: {legacy_loan.patron_barcode} "
                    f"Item Barcode:{legacy_loan.item_barcode}"
                )
                return TransactionResult(False, False, "", error_message, error_message)
            loan = self.folio_client.folio_post(path, data)
            logger.debug(
                "Successfully checked out by barcode (item barcode %s) in %ss",
                legacy_loan.item_barcode,
                f"{(time.time() - t0_function):.2f}",
            )
            return TransactionResult(
                True, False, loan, "", i18n_t("Successfully checked out by barcode")
            )
        except FolioValidationError as fve:
            error_message_from_folio = self.folio_client.handle_json_response(fve.response)[
                "errors"
            ][0]["message"]
            stat_message = error_message_from_folio
            error_message = error_message_from_folio
            if "has the item status" in error_message_from_folio:
                stat_message = re.findall(
                    r"(?<=has the item status\s).*(?=\sand cannot be checked out)",
                    error_message_from_folio,
                )[0]
                error_message = f"{stat_message} for item with barcode {legacy_loan.item_barcode}"
                return TransactionResult(
                    False,
                    True,
                    None,
                    error_message_from_folio,
                    stat_message,
                )
            elif "No item with barcode" in error_message_from_folio:
                error_message = f"No item with barcode {legacy_loan.item_barcode} in FOLIO"
                stat_message = i18n_t("Item barcode not in FOLIO")
                self.missing_item_barcodes.add(legacy_loan.item_barcode)
                return TransactionResult(
                    False,
                    False,
                    None,
                    error_message_from_folio,
                    stat_message,
                )

            elif "find user with matching barcode" in error_message_from_folio:
                self.missing_patron_barcodes.add(legacy_loan.patron_barcode)
                error_message = f"No patron with barcode {legacy_loan.patron_barcode} in FOLIO"
                stat_message = i18n_t("Patron barcode not in FOLIO")
                return TransactionResult(
                    False,
                    False,
                    None,
                    error_message_from_folio,
                    stat_message,
                )
            elif "Cannot check out item that already has an open" in error_message_from_folio:
                logger.error(
                    f"Item already has an open loan. Patron barcode: {legacy_loan.patron_barcode} "
                    f"Item Barcode:{legacy_loan.item_barcode}"
                )
                return TransactionResult(
                    False,
                    False,
                    None,
                    error_message_from_folio,
                    error_message_from_folio,
                )
            elif "Item is already checked out" in error_message_from_folio:
                logger.error(
                    f"Item is already checked out. Patron barcode: {legacy_loan.patron_barcode} "
                    f"Item Barcode:{legacy_loan.item_barcode}"
                )
                return TransactionResult(
                    False,
                    True,
                    None,
                    error_message_from_folio,
                    error_message_from_folio,
                )
            logger.error(
                f"{error_message} "
                f"Patron barcode: {legacy_loan.patron_barcode} "
                f"Item Barcode:{legacy_loan.item_barcode}"
            )
            self.migration_report.add("Details", stat_message)
            return TransactionResult(
                False, True, None, error_message, i18n_t("Check out error") + f": {stat_message}"
            )
        except FolioInternalServerError as fise:
            logger.exception(
                "Internal server error\tPOST FAILED %s\n\t%s\n\t%s",
                path,
                json.dumps(data),
                str(fise),
            )
            return TransactionResult(
                False,
                False,
                None,
                str(fise),
                i18n_t("Internal server error during checkout"),
            )
        except FolioClientError as fce:
            logger.exception(
                "%s\tPOST FAILED %s\n\t%s\n\t%s",
                fce.response.status_code,
                fce.request.url,
                json.dumps(data),
                fce.response.text,
            )
            return TransactionResult(
                False,
                False,
                None,
                f"HTTP {fce.response.status_code}",
                i18n_t("Failed checkout http status %{code}", code=fce.response.status_code),
            )
        except FolioConnectionError as fce:
            logger.exception(
                "Connection error\tPOST FAILED %s\n\t%s\n\t%s",
                fce.request.url,
                json.dumps(data),
                str(fce),
            )
            return TransactionResult(
                False,
                False,
                None,
                "Connection error",
                i18n_t("Connection error during checkout"),
            )

    @staticmethod
    def create_request(
        folio_client: FolioClient, legacy_request: LegacyRequest, migration_report: MigrationReport
    ):
        try:
            path = "/circulation/requests"
            data = legacy_request.serialize()
            # mod-circulation only honors the patron block override when creating requests.
            data["requestProcessingParameters"] = {
                "overrideBlocks": {
                    "patronBlock": {},
                    "comment": "Migrated from legacy system",
                }
            }
            _ = folio_client.folio_post(path, data)
            logger.debug(f"POST {path}\t{json.dumps(data)}")
            logger.info(
                "%s Successfully created %s",
                HTTPStatus.OK,
                legacy_request.request_type,
            )
            return True
        except FolioValidationError as fve:
            # The migrator decides what to do with validation errors (e.g. inactive users),
            # and is responsible for logging the failure if it is final.
            logger.exception(
                "Request validation failed: %s", "; ".join(request_error_messages(fve))
            )
            raise
        except (FolioConnectionError, FolioClientError) as fce:
            if client_response := getattr(fce, "response", None):
                message = (
                    f"HTTP {client_response.status_code} Error creating request: "
                    f"{client_response.text}"
                )
                logger.exception(message)
                migration_report.add_general_statistics(
                    i18n_t("HTTP %{code} Error creating request", code=client_response.status_code)
                    + f": {client_response.text}"
                )
            else:
                message = f"Connection error creating request: {fce}"
                logger.exception(message)
                migration_report.add_general_statistics(
                    i18n_t("Connection error creating request")
                )
            Helper.log_issue(
                "REQ-CREATE-CLIENT-ERROR",
                legacy_request.item_barcode,
                json.dumps(legacy_request.to_source_dict()),
                message=message,
            )
            return False
        except FolioServerError as fse:
            message = f"HTTP {fse.response.status_code} Server error creating request"
            logger.exception("%s: %s", message, fse.response.text)
            migration_report.add_general_statistics(
                i18n_t("HTTP %{code} Error creating request", code=fse.response.status_code)
            )
            Helper.log_issue(
                "REQ-CREATE-SERVER-ERROR",
                legacy_request.item_barcode,
                json.dumps(legacy_request.to_source_dict()),
                message=f"{message}: {fse.response.text}",
            )
            return False
        except Exception as exception:
            logger.exception(exception, exc_info=True)
            migration_report.add("Details", exception)
            Helper.log_issue(
                "REQ-CREATE-ERROR",
                legacy_request.item_barcode,
                json.dumps(legacy_request.to_source_dict()),
                message=str(exception),
            )
            return False

    def load_migrated_user_barcodes(self, user_barcodes, patron_files, folder_structure):
        if any(patron_files):
            for filedef in patron_files:
                my_path = folder_structure.results_folder / filedef.file_name
                with open(my_path) as patron_file:
                    for row in patron_file:
                        rec = json.loads(row)
                        user_barcodes.add(rec.get("barcode", "None"))
            logger.info("Loaded %s barcodes from users", len(user_barcodes))

    def load_migrated_item_barcodes(self, item_barcodes, item_files, folder_structure):
        if any(item_files):
            for filedef in item_files:
                my_path = folder_structure.results_folder / filedef.file_name
                with open(my_path) as item_file:
                    for row in item_file:
                        rec = json.loads(row)
                        item_barcodes.add(rec.get("barcode", "None"))
            logger.info("Loaded %s barcodes from items", len(item_barcodes))

    @staticmethod
    def extend_open_loan(folio_client: FolioClient, loan, extension_due_date, extend_out_date):
        try:
            loan_to_put = copy.deepcopy(loan)
            del loan_to_put["metadata"]
            loan_to_put["dueDate"] = extension_due_date.isoformat()
            loan_to_put["loanDate"] = extend_out_date.isoformat()
            url = f"/circulation/loans/{loan_to_put['id']}"

            with folio_client.get_folio_http_client() as http_client:
                req = http_client.put(url, json=loan_to_put, timeout=None)
            logger.info(
                "%s\tPUT Extend loan %s to %s\t %s",
                req.status_code,
                loan_to_put["id"],
                loan_to_put["dueDate"],
                url,
            )
            if str(req.status_code) == "422":
                logger.error(
                    "%s\t%s",
                    json.loads(req.text)["errors"][0]["message"],
                    json.dumps(loan_to_put),
                )
                return False
            else:
                req.raise_for_status()
                logger.info("%s Successfully Extended loan", req.status_code)
            return True
        except Exception:
            logger.exception(
                "PUT FAILED Extend loan to %s\t %s\t%s",
                loan_to_put["dueDate"],
                url,
                json.dumps(loan_to_put),
            )
            return False
