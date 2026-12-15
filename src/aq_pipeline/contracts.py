"""Data contracts: a YAML file per table says what the table promises, and this module checks it.

A contract declares, for one warehouse table:
  * schema      - column names and types, nullability, value ranges, allowed values
  * identity    - the primary key must be unique
  * volume      - a minimum row count
  * freshness   - the newest row must be no older than N hours
  * rules       - custom SQL predicates that must hold for every row (like dbt's custom tests)

Where `quality.py` checks one day's load before publishing, contracts check the *table as it stands*
and are what a consumer of the table can rely on. Contract results are stored in `contract_results`,
and the Markdown documentation in `docs/data_contracts.md` is generated from the same YAML files.
"""

from __future__ import annotations

import re
import sqlite3
from collections.abc import Iterable, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, date, datetime, timedelta, timezone
from pathlib import Path

import yaml

from . import config, load

CRITICAL = "critical"
WARNING = "warning"
SEVERITIES = (CRITICAL, WARNING)
SQL_TYPES = ("TEXT", "INTEGER", "REAL")

_IDENT = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")
_OFFSET = re.compile(r"^([+-])(\d{2}):(\d{2})$")

_TOP_KEYS = {"table", "description", "owner", "primary_key", "freshness", "volume", "columns", "rules"}
_COLUMN_KEYS = {"name", "type", "nullable", "min", "max", "allowed_values", "max_null_rate"}
_FRESHNESS_KEYS = {"column", "kind", "utc_offset", "max_age_hours", "severity"}


class ContractError(ValueError):
    """A contract file is malformed (unknown key, bad type, unsafe identifier...)."""


class ContractViolation(RuntimeError):
    """A table broke one or more critical promises in its contract."""


@dataclass(frozen=True)
class Column:
    name: str
    type: str
    nullable: bool = True
    min: float | None = None
    max: float | None = None
    allowed_values: tuple[str, ...] | None = None
    max_null_rate: float | None = None


@dataclass(frozen=True)
class Freshness:
    column: str
    kind: str  # "timestamp" or "date"
    max_age_hours: float
    utc_offset: str = "+00:00"
    severity: str = CRITICAL


@dataclass(frozen=True)
class Rule:
    name: str
    sql: str
    description: str = ""
    severity: str = CRITICAL


@dataclass(frozen=True)
class Contract:
    table: str
    description: str
    owner: str
    primary_key: tuple[str, ...]
    columns: tuple[Column, ...]
    freshness: Freshness | None = None
    min_rows: int | None = None
    rules: tuple[Rule, ...] = field(default_factory=tuple)


@dataclass
class ContractResult:
    table: str
    check: str
    severity: str
    passed: bool
    observed: str
    expected: str

    def to_dict(self) -> dict:
        return asdict(self)


# --------------------------------------------------------------------------- loading


def _ident(value: object, where: str) -> str:
    if not isinstance(value, str) or not _IDENT.match(value):
        raise ContractError(f"{where}: {value!r} is not a safe SQL identifier")
    return value


def _unknown(keys: Iterable[str], allowed: set[str], where: str) -> None:
    extra = sorted(set(keys) - allowed)
    if extra:
        raise ContractError(f"{where}: unknown key(s) {extra} (allowed: {sorted(allowed)})")


def _parse_column(raw: dict, table: str) -> Column:
    where = f"{table}.columns"
    if not isinstance(raw, dict):
        raise ContractError(f"{where}: each column must be a mapping")
    _unknown(raw, _COLUMN_KEYS, where)
    name = _ident(raw.get("name"), f"{where}.name")
    col_type = str(raw.get("type", "")).upper()
    if col_type not in SQL_TYPES:
        raise ContractError(f"{where}.{name}: type must be one of {SQL_TYPES}, got {raw.get('type')!r}")
    allowed = raw.get("allowed_values")
    if allowed is not None and (not isinstance(allowed, list) or not allowed):
        raise ContractError(f"{where}.{name}: allowed_values must be a non-empty list")
    rate = raw.get("max_null_rate")
    if rate is not None and not 0 <= float(rate) <= 1:
        raise ContractError(f"{where}.{name}: max_null_rate must be between 0 and 1")
    return Column(
        name=name,
        type=col_type,
        nullable=bool(raw.get("nullable", True)),
        min=None if raw.get("min") is None else float(raw["min"]),
        max=None if raw.get("max") is None else float(raw["max"]),
        allowed_values=None if allowed is None else tuple(str(v) for v in allowed),
        max_null_rate=None if rate is None else float(rate),
    )


def _parse_freshness(raw: dict, table: str) -> Freshness:
    where = f"{table}.freshness"
    _unknown(raw, _FRESHNESS_KEYS, where)
    if raw.get("kind") not in ("timestamp", "date"):
        raise ContractError(f"{where}.kind must be 'timestamp' or 'date'")
    offset = str(raw.get("utc_offset", "+00:00"))
    if not _OFFSET.match(offset):
        raise ContractError(f"{where}.utc_offset must look like +05:30, got {offset!r}")
    severity = raw.get("severity", CRITICAL)
    if severity not in SEVERITIES:
        raise ContractError(f"{where}.severity must be one of {SEVERITIES}")
    hours = float(raw.get("max_age_hours", 0))
    if hours <= 0:
        raise ContractError(f"{where}.max_age_hours must be positive")
    return Freshness(_ident(raw.get("column"), f"{where}.column"), raw["kind"], hours, offset, severity)


def parse_contract(raw: dict) -> Contract:
    if not isinstance(raw, dict):
        raise ContractError("a contract file must contain a mapping")
    _unknown(raw, _TOP_KEYS, "contract")
    table = _ident(raw.get("table"), "table")
    columns = tuple(_parse_column(c, table) for c in raw.get("columns") or [])
    if not columns:
        raise ContractError(f"{table}: at least one column is required")
    names = [c.name for c in columns]
    if len(set(names)) != len(names):
        raise ContractError(f"{table}: duplicate column names")

    primary_key = tuple(_ident(c, f"{table}.primary_key") for c in raw.get("primary_key") or [])
    unknown_pk = [c for c in primary_key if c not in names]
    if unknown_pk:
        raise ContractError(f"{table}: primary_key refers to undeclared column(s) {unknown_pk}")

    freshness = _parse_freshness(raw["freshness"], table) if raw.get("freshness") else None
    if freshness and freshness.column not in names:
        raise ContractError(f"{table}: freshness.column {freshness.column!r} is not a declared column")

    rules = []
    for r in raw.get("rules") or []:
        if not isinstance(r, dict) or "name" not in r or "sql" not in r:
            raise ContractError(f"{table}.rules: every rule needs a name and a sql predicate")
        severity = r.get("severity", CRITICAL)
        if severity not in SEVERITIES:
            raise ContractError(f"{table}.rules.{r['name']}: severity must be one of {SEVERITIES}")
        rules.append(Rule(_ident(r["name"], f"{table}.rules.name"), str(r["sql"]),
                          str(r.get("description", "")), severity))

    volume = raw.get("volume") or {}
    return Contract(
        table=table,
        description=str(raw.get("description", "")),
        owner=str(raw.get("owner", "")),
        primary_key=primary_key,
        columns=columns,
        freshness=freshness,
        min_rows=None if volume.get("min_rows") is None else int(volume["min_rows"]),
        rules=tuple(rules),
    )


def load_contracts(directory: str | Path | None = None) -> list[Contract]:
    """Load every `*.yml` contract in the directory (default `contracts/`), sorted by table name."""
    folder = Path(directory) if directory else config.contracts_dir()
    files = sorted(folder.glob("*.yml"))
    if not files:
        raise ContractError(f"no contract files (*.yml) found in {folder}")
    contracts = []
    for path in files:
        try:
            contracts.append(parse_contract(yaml.safe_load(path.read_text(encoding="utf-8"))))
        except (ContractError, yaml.YAMLError) as exc:
            raise ContractError(f"{path.name}: {exc}") from exc
    return sorted(contracts, key=lambda c: c.table)


# --------------------------------------------------------------------------- checking


def _fmt(n: float) -> str:
    return f"{n:g}"


def _parse_offset(offset: str) -> timezone:
    sign, hh, mm = _OFFSET.match(offset).groups()
    delta = timedelta(hours=int(hh), minutes=int(mm))
    return timezone(-delta if sign == "-" else delta)


def _instant(value: str, fresh: Freshness) -> datetime:
    """Turn the newest value of the freshness column into an aware datetime."""
    tz = _parse_offset(fresh.utc_offset)
    if fresh.kind == "date":
        # a calendar day counts as observed when it ends
        return datetime.combine(date.fromisoformat(value) + timedelta(days=1), datetime.min.time(), tz)
    parsed = datetime.fromisoformat(value)
    return parsed if parsed.tzinfo else parsed.replace(tzinfo=tz)


def check_contract(conn: sqlite3.Connection, contract: Contract, *, now: datetime) -> list[ContractResult]:
    """Check one table against its contract. `now` must be timezone-aware."""
    if now.tzinfo is None:
        raise ValueError("`now` must be timezone-aware")
    t = contract.table
    results: list[ContractResult] = []

    def add(check: str, severity: str, passed: bool, observed: str, expected: str) -> None:
        results.append(ContractResult(t, check, severity, bool(passed), observed, expected))

    actual = {row[1]: (row[2] or "").upper() for row in conn.execute(f"PRAGMA table_info({t})")}
    if not actual:
        add("table_exists", CRITICAL, False, "table not found", "table exists")
        return results

    declared = {c.name: c.type for c in contract.columns}
    missing = sorted(set(declared) - set(actual))
    wrong_type = sorted(f"{n}: {actual[n]} (expected {declared[n]})" for n in declared
                        if n in actual and actual[n] != declared[n])
    unexpected = sorted(set(actual) - set(declared))
    add("columns_present", CRITICAL, not missing, f"missing={missing}", "missing=[]")
    add("column_types", CRITICAL, not wrong_type, f"mismatched={wrong_type}", "mismatched=[]")
    add("no_undeclared_columns", WARNING, not unexpected, f"extra={unexpected}", "extra=[]  (schema drift)")
    if missing:  # the remaining checks would only fail with SQL errors
        return results

    (total,) = conn.execute(f"SELECT COUNT(*) FROM {t}").fetchone()

    if contract.min_rows is not None:
        add("min_rows", CRITICAL, total >= contract.min_rows, f"rows={total}", f"rows>={contract.min_rows}")

    if contract.primary_key:
        keys = ", ".join(contract.primary_key)
        (dupes,) = conn.execute(
            f"SELECT COUNT(*) FROM (SELECT 1 FROM {t} GROUP BY {keys} HAVING COUNT(*) > 1)"
        ).fetchone()
        add(f"unique_key[{keys}]", CRITICAL, dupes == 0, f"duplicate_keys={dupes}", "duplicate_keys=0")

    for col in contract.columns:
        n = col.name
        if not col.nullable:
            (nulls,) = conn.execute(f"SELECT COUNT(*) FROM {t} WHERE {n} IS NULL").fetchone()
            add(f"not_null[{n}]", CRITICAL, nulls == 0, f"null_rows={nulls}", "null_rows=0")
        if col.max_null_rate is not None and total:
            (rate,) = conn.execute(f"SELECT AVG({n} IS NULL) FROM {t}").fetchone()
            add(f"null_rate[{n}]", WARNING, rate <= col.max_null_rate,
                f"{rate:.1%}", f"<= {col.max_null_rate:.0%}")
        if col.min is not None or col.max is not None:
            clauses, params = [], []
            if col.min is not None:
                clauses.append(f"{n} < ?")
                params.append(col.min)
            if col.max is not None:
                clauses.append(f"{n} > ?")
                params.append(col.max)
            (bad,) = conn.execute(
                f"SELECT COUNT(*) FROM {t} WHERE {n} IS NOT NULL AND ({' OR '.join(clauses)})", params
            ).fetchone()
            low = "-inf" if col.min is None else _fmt(col.min)
            high = "inf" if col.max is None else _fmt(col.max)
            add(f"range[{n}]", CRITICAL, bad == 0, f"out_of_range_rows={bad}", f"all in [{low}, {high}]")
        if col.allowed_values is not None:
            marks = ", ".join("?" for _ in col.allowed_values)
            (bad,) = conn.execute(
                f"SELECT COUNT(*) FROM {t} WHERE {n} IS NOT NULL AND {n} NOT IN ({marks})",
                col.allowed_values,
            ).fetchone()
            add(f"allowed_values[{n}]", CRITICAL, bad == 0, f"unexpected_rows={bad}",
                f"one of {len(col.allowed_values)} allowed values")

    for rule in contract.rules:
        (bad,) = conn.execute(f"SELECT COUNT(*) FROM {t} WHERE NOT ({rule.sql})").fetchone()
        add(f"rule[{rule.name}]", rule.severity, bad == 0, f"violating_rows={bad}", "violating_rows=0")

    if contract.freshness:
        f = contract.freshness
        (newest,) = conn.execute(f"SELECT MAX({f.column}) FROM {t}").fetchone()
        if newest is None:
            add("freshness", f.severity, False, "no rows", f"newest row <= {_fmt(f.max_age_hours)}h old")
        else:
            age_h = (now - _instant(newest, f)).total_seconds() / 3600
            add("freshness", f.severity, age_h <= f.max_age_hours,
                f"newest={newest}, age={age_h:.1f}h", f"age <= {_fmt(f.max_age_hours)}h")
    return results


def check_all(
    conn: sqlite3.Connection,
    contracts: Sequence[Contract],
    *,
    now: datetime | None = None,
) -> list[ContractResult]:
    when = now or datetime.now(UTC)
    results: list[ContractResult] = []
    for contract in contracts:
        results.extend(check_contract(conn, contract, now=when))
    return results


def persist(conn: sqlite3.Connection, results: Sequence[ContractResult]) -> None:
    stamp = load.utcnow_iso()
    conn.executemany(
        "INSERT INTO contract_results "
        "(checked_at, table_name, check_name, severity, passed, observed, expected) "
        "VALUES (?, ?, ?, ?, ?, ?, ?)",
        [(stamp, r.table, r.check, r.severity, int(r.passed), r.observed, r.expected) for r in results],
    )


def failures(results: Sequence[ContractResult], severity: str = CRITICAL) -> list[ContractResult]:
    return [r for r in results if not r.passed and r.severity == severity]


def enforce(results: Sequence[ContractResult]) -> None:
    """Raise ContractViolation if any critical promise is broken (warnings are not fatal)."""
    broken = failures(results)
    if broken:
        detail = "; ".join(
            f"{r.table}.{r.check} (observed {r.observed}, expected {r.expected})" for r in broken
        )
        raise ContractViolation(f"{len(broken)} critical contract check(s) failed: {detail}")


# --------------------------------------------------------------------------- documentation


def render_markdown(contracts: Sequence[Contract]) -> str:
    """Documentation generated from the contracts, so docs and checks can never disagree."""
    out = [
        "# Data contracts",
        "",
        "Generated from the YAML files in `contracts/` with `python run_pipeline.py contracts docs`.",
        "Do not edit by hand: change the contract and regenerate.",
        "",
    ]
    for c in contracts:
        out += [f"## `{c.table}`", "", c.description, ""]
        out.append(f"- **Owner:** {c.owner or 'unassigned'}")
        if c.primary_key:
            out.append(f"- **Primary key:** {', '.join(f'`{k}`' for k in c.primary_key)}")
        if c.min_rows is not None:
            out.append(f"- **Minimum rows:** {c.min_rows}")
        if c.freshness:
            f = c.freshness
            out.append(
                f"- **Freshness:** newest `{f.column}` at most {_fmt(f.max_age_hours)} hours old "
                f"({f.severity})"
            )
        out += ["", "| Column | Type | Nullable | Promise |", "|---|---|---|---|"]
        for col in c.columns:
            promises = []
            if col.min is not None:
                promises.append(f"min {_fmt(col.min)}")
            if col.max is not None:
                promises.append(f"max {_fmt(col.max)}")
            if col.allowed_values:
                promises.append("one of: " + ", ".join(col.allowed_values))
            if col.max_null_rate is not None:
                promises.append(f"null rate at most {col.max_null_rate:.0%}")
            out.append(
                f"| `{col.name}` | {col.type} | {'yes' if col.nullable else 'no'} | {'; '.join(promises)} |"
            )
        if c.rules:
            out += ["", "Rules that must hold for every row:", ""]
            out += [f"- `{r.name}`: {r.description or r.sql} (`{r.sql}`)" for r in c.rules]
        out.append("")
    return "\n".join(out)
