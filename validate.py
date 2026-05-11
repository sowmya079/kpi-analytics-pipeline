"""
pipeline/validate.py
Contract validation and data quality checks applied at the transformation stage.
Failures are logged and optionally raise exceptions based on configured thresholds.
"""

import logging
from dataclasses import dataclass, field
from typing import Optional
import pandas as pd
from utils.snowflake_connector import get_snowflake_engine

logger = logging.getLogger(__name__)


@dataclass
class ValidationResult:
    check_name: str
    passed: bool
    failure_count: int = 0
    failure_rate: float = 0.0
    details: str = ""


@dataclass
class ValidationReport:
    schema: str
    table: str
    results: list[ValidationResult] = field(default_factory=list)

    @property
    def overall_failure_rate(self) -> float:
        if not self.results:
            return 0.0
        failed = [r for r in self.results if not r.passed]
        return len(failed) / len(self.results)

    def summary(self) -> str:
        passed = sum(1 for r in self.results if r.passed)
        return (
            f"Validation: {passed}/{len(self.results)} checks passed "
            f"({self.overall_failure_rate:.1%} failure rate)"
        )


class DataValidator:
    """
    Applies contract validation rules to incoming structured and semi-structured datasets.
    Validation is embedded at each transformation stage rather than applied as an afterthought.
    """

    def __init__(self, df: pd.DataFrame, table_name: str):
        self.df = df
        self.table_name = table_name
        self.results: list[ValidationResult] = []

    def check_nulls(self, columns: list[str], max_null_rate: float = 0.02) -> "DataValidator":
        for col in columns:
            if col not in self.df.columns:
                self.results.append(ValidationResult(
                    check_name=f"null_check:{col}",
                    passed=False,
                    details=f"Column '{col}' not found in dataset",
                ))
                continue
            null_rate = self.df[col].isna().mean()
            passed = null_rate <= max_null_rate
            self.results.append(ValidationResult(
                check_name=f"null_check:{col}",
                passed=passed,
                failure_rate=null_rate,
                failure_count=int(self.df[col].isna().sum()),
                details=f"Null rate {null_rate:.2%} (threshold: {max_null_rate:.2%})",
            ))
        return self

    def check_no_duplicates(self, key_columns: list[str]) -> "DataValidator":
        subset = [c for c in key_columns if c in self.df.columns]
        dup_count = self.df.duplicated(subset=subset).sum()
        passed = dup_count == 0
        self.results.append(ValidationResult(
            check_name=f"duplicate_check:{'+'.join(key_columns)}",
            passed=passed,
            failure_count=int(dup_count),
            failure_rate=dup_count / max(len(self.df), 1),
            details=f"{dup_count} duplicate rows on key [{', '.join(key_columns)}]",
        ))
        return self

    def check_referential_integrity(
        self, fk_col: str, ref_df: pd.DataFrame, ref_col: str
    ) -> "DataValidator":
        if fk_col not in self.df.columns:
            self.results.append(ValidationResult(
                check_name=f"ref_integrity:{fk_col}",
                passed=False,
                details=f"FK column '{fk_col}' missing",
            ))
            return self
        orphan_mask = ~self.df[fk_col].isin(ref_df[ref_col])
        orphan_count = orphan_mask.sum()
        passed = orphan_count == 0
        self.results.append(ValidationResult(
            check_name=f"ref_integrity:{fk_col}->{ref_col}",
            passed=passed,
            failure_count=int(orphan_count),
            failure_rate=orphan_count / max(len(self.df), 1),
            details=f"{orphan_count} rows with unresolvable FK in '{fk_col}'",
        ))
        return self

    def check_value_range(
        self, col: str, min_val: Optional[float] = None, max_val: Optional[float] = None
    ) -> "DataValidator":
        if col not in self.df.columns:
            return self
        mask = pd.Series([False] * len(self.df))
        if min_val is not None:
            mask |= self.df[col] < min_val
        if max_val is not None:
            mask |= self.df[col] > max_val
        violation_count = mask.sum()
        passed = violation_count == 0
        self.results.append(ValidationResult(
            check_name=f"range_check:{col}",
            passed=passed,
            failure_count=int(violation_count),
            failure_rate=violation_count / max(len(self.df), 1),
            details=f"{violation_count} values outside [{min_val}, {max_val}]",
        ))
        return self

    def check_schema_conformance(self, expected_columns: list[str]) -> "DataValidator":
        missing = set(expected_columns) - set(self.df.columns)
        passed = len(missing) == 0
        self.results.append(ValidationResult(
            check_name="schema_conformance",
            passed=passed,
            failure_count=len(missing),
            details=f"Missing columns: {missing}" if missing else "All expected columns present",
        ))
        return self

    def report(self) -> ValidationReport:
        report = ValidationReport(schema="raw", table=self.table_name, results=self.results)
        for r in self.results:
            level = logging.INFO if r.passed else logging.WARNING
            logger.log(level, "[%s] %s — %s", self.table_name, r.check_name, r.details)
        logger.info(report.summary())
        return report


def run_validation(schema: str, fail_threshold: float = 0.05, **kwargs) -> dict:
    """
    Airflow-callable entry point. Loads raw tables from Snowflake and runs
    validation checks. Raises ValueError if overall failure rate exceeds threshold.
    """
    engine = get_snowflake_engine()

    tables_config = {
        "raw_transactions": {
            "null_checks": ["transaction_id", "amount", "transaction_date", "cost_center_id"],
            "key_columns": ["transaction_id"],
            "range_checks": {"amount": (0, 1_000_000)},
            "schema_columns": [
                "transaction_id", "amount", "transaction_date",
                "cost_center_id", "product_id", "supplier_id",
            ],
        },
        "raw_supply_chain_events": {
            "null_checks": ["event_id", "supplier_id", "event_date", "delivery_status"],
            "key_columns": ["event_id"],
            "range_checks": {},
            "schema_columns": ["event_id", "supplier_id", "event_date", "delivery_status", "lead_time_days"],
        },
    }

    all_reports = {}
    for table, config in tables_config.items():
        df = pd.read_sql(f"SELECT * FROM {schema}.{table} LIMIT 500000", engine)
        validator = (
            DataValidator(df, table)
            .check_schema_conformance(config["schema_columns"])
            .check_nulls(config["null_checks"])
            .check_no_duplicates(config["key_columns"])
        )
        for col, (min_v, max_v) in config.get("range_checks", {}).items():
            validator.check_value_range(col, min_v, max_v)

        report = validator.report()
        all_reports[table] = report

        if report.overall_failure_rate > fail_threshold:
            raise ValueError(
                f"Validation failed for {table}: "
                f"{report.overall_failure_rate:.1%} failure rate exceeds threshold {fail_threshold:.1%}"
            )

    return {t: r.summary() for t, r in all_reports.items()}
