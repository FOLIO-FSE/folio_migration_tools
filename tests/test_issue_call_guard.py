"""Guard against new free-text data issue calls.

Data issues must be logged with Helper.log_issue and a code from issue_codes. The legacy
functions log_data_issue and log_data_issue_failed take a free-text message and store no code,
so new calls to them are not allowed. ALLOWED lists the calls that remain, per file. The counts
may only shrink: when you convert a call site, lower the count here (the test fails until you do).

To fix a failure for a new call: add an IssueCode to src/folio_migration_tools/issue_codes.py
and call Helper.log_issue(code, id, legacy_value, **params) instead.
"""

import ast
from collections import Counter
from pathlib import Path

SRC = Path(__file__).resolve().parent.parent / "src"
LEGACY_FUNCTIONS = {"log_data_issue", "log_data_issue_failed"}

ALLOWED = {
    "folio_migration_tools/circulation_helper.py": 3,
    "folio_migration_tools/circulation_prevalidation.py": 5,
    "folio_migration_tools/mapper_base.py": 1,
    "folio_migration_tools/mapping_file_transformation/item_mapper.py": 1,
    "folio_migration_tools/mapping_file_transformation/order_mapper.py": 1,
    "folio_migration_tools/marc_rules_transformation/conditions.py": 4,
    "folio_migration_tools/marc_rules_transformation/hrid_handler.py": 2,
    "folio_migration_tools/marc_rules_transformation/marc_reader_wrapper.py": 6,
    "folio_migration_tools/marc_rules_transformation/rules_mapper_base.py": 7,
    "folio_migration_tools/marc_rules_transformation/rules_mapper_bibs.py": 10,
    "folio_migration_tools/migration_tasks/items_transformer.py": 1,
    "folio_migration_tools/migration_tasks/loans_migrator.py": 1,
    "folio_migration_tools/migration_tasks/organization_transformer.py": 2,
    "folio_migration_tools/migration_tasks/requests_migrator.py": 6,
    "folio_migration_tools/migration_tasks/user_transformer.py": 4,
    "folio_migration_tools/transaction_migration/legacy_loan.py": 6,
}


def _count_legacy_calls() -> Counter:
    counts: Counter = Counter()
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name in LEGACY_FUNCTIONS:
                counts[path.relative_to(SRC).as_posix()] += 1
    return counts


def test_no_new_free_text_issue_calls():
    counts = _count_legacy_calls()
    added = {f: n for f, n in counts.items() if n > ALLOWED.get(f, 0)}
    assert not added, (
        "New calls to log_data_issue/log_data_issue_failed found in "
        f"{sorted(added)}. Add an IssueCode in issue_codes.py and call Helper.log_issue instead."
    )


def test_allowlist_is_not_stale():
    counts = _count_legacy_calls()
    stale = {f: (n, counts.get(f, 0)) for f, n in ALLOWED.items() if counts.get(f, 0) < n}
    assert not stale, (
        "Calls were converted but ALLOWED was not lowered in tests/test_issue_call_guard.py: "
        f"{stale} (allowed, actual)."
    )


def test_log_issue_calls_use_registered_codes():
    from folio_migration_tools import issue_codes

    unknown = []
    for path in SRC.rglob("*.py"):
        for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
            if not isinstance(node, ast.Call):
                continue
            func = node.func
            name = func.attr if isinstance(func, ast.Attribute) else getattr(func, "id", None)
            if name != "log_issue" or not node.args:
                continue
            first = node.args[0]
            if isinstance(first, ast.Constant) and first.value not in issue_codes.REGISTRY:
                unknown.append(f"{path.relative_to(SRC).as_posix()}:{node.lineno} {first.value}")
    assert not unknown, f"log_issue called with codes missing from the registry: {unknown}"
