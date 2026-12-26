"""Load and validate the metadata (YAML) that drives LakeBridge."""
from __future__ import annotations

import os
import re
from pathlib import Path
from typing import Literal

import yaml
from pydantic import (BaseModel, ConfigDict, Field, ValidationError,
                      field_validator, model_validator)

PROJECT_ROOT = Path(__file__).resolve().parents[2]
CONFIG_DIR = Path(os.environ.get("LAKEBRIDGE_CONFIG_DIR", PROJECT_ROOT / "config"))

CRON_PRESETS = {"@hourly", "@daily", "@weekly", "@monthly"}
CRON_FIELD = re.compile(r"^[0-9*/,\-?A-Za-z]+$")
IDENTIFIER = re.compile(r"^[A-Za-z_][A-Za-z0-9_]*$")


class ConfigError(Exception):
    """One or more configuration files are invalid."""

    def __init__(self, problems):
        self.problems = list(problems)
        super().__init__("\n".join(self.problems))


class Strict(BaseModel):
    """Unknown keys are errors, so a typo in a YAML file cannot go unnoticed."""

    model_config = ConfigDict(extra="forbid", populate_by_name=True)


def _identifier(value: str) -> str:
    if not IDENTIFIER.match(value):
        raise ValueError(f"'{value}' is not a valid name (letters, digits and _ only)")
    return value


# ---------- Per-table specification ----------
class SourceRef(Strict):
    db_schema: str = Field(alias="schema")
    table: str
    primary_key: list[str] = Field(min_length=1)

    @field_validator("db_schema", "table")
    @classmethod
    def _names(cls, v: str) -> str:
        return _identifier(v)

    @field_validator("primary_key")
    @classmethod
    def _key(cls, v: list[str]) -> list[str]:
        for column in v:
            _identifier(column)
        if len(set(v)) != len(v):
            raise ValueError("primary_key lists the same column twice")
        return v


class LoadSpec(Strict):
    mode: Literal["full", "incremental"] = "full"
    watermark_column: str | None = None
    partition_by: list[str] = Field(default_factory=list)
    keep_history: bool = False   # full loads only: append each snapshot instead of replacing the last one

    @model_validator(mode="after")
    def _consistent(self):
        if self.mode == "incremental" and not self.watermark_column:
            raise ValueError("load.mode 'incremental' needs load.watermark_column")
        if self.keep_history and self.mode != "full":
            raise ValueError("load.keep_history only applies to load.mode 'full' "
                             "(incremental loads always keep every row)")
        return self


class SilverRule(Strict):
    name: str
    expression: str = Field(min_length=1)

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        return _identifier(v)


class SilverSpec(Strict):
    dedupe_by: list[str] = Field(min_length=1)
    order_by: str = "_ingested_at"
    trim_strings: bool = True
    rules: list[SilverRule] = Field(default_factory=list)

    @model_validator(mode="after")
    def _unique_rule_names(self):
        names = [r.name for r in self.rules]
        if len(set(names)) != len(names):
            raise ValueError("silver.rules has two rules with the same name")
        return self


class ReconcileSpec(Strict):
    count: bool = True
    schema_parity: bool = True
    row_values: bool = True            # compare every row's content, key by key (the strongest check)
    checksum_columns: list[str] = Field(default_factory=list)
    tolerance: float = Field(0.0, ge=0)


class TableSpec(Strict):
    table: str
    description: str = ""
    source: SourceRef
    load: LoadSpec = Field(default_factory=LoadSpec)
    schedule: str
    silver: SilverSpec
    reconcile: ReconcileSpec = Field(default_factory=ReconcileSpec)

    @field_validator("table")
    @classmethod
    def _table(cls, v: str) -> str:
        return _identifier(v)

    @field_validator("schedule")
    @classmethod
    def _schedule(cls, v: str) -> str:
        v = v.strip()
        parts = v.split()
        if v in CRON_PRESETS:
            return v
        if len(parts) != 5 or not all(CRON_FIELD.match(p) for p in parts):
            raise ValueError(f"'{v}' is not a valid cron schedule (expected 5 fields, e.g. '0 2 * * *')")
        return v


class GoldSpec(Strict):
    """A business table built with SQL from silver tables."""

    name: str
    description: str = ""
    depends_on: list[str] = Field(min_length=1)   # silver tables the SQL reads, by table name
    sql: str = Field(min_length=1)

    @field_validator("name")
    @classmethod
    def _name(cls, v: str) -> str:
        return _identifier(v)

    @field_validator("depends_on")
    @classmethod
    def _depends(cls, v: list[str]) -> list[str]:
        for table in v:
            _identifier(table)
        if len(set(v)) != len(v):
            raise ValueError("depends_on lists the same table twice")
        return v


# ---------- Global configuration ----------
class SourceDb(Strict):
    host: str
    port: int = 5432
    database: str
    user: str
    password_env: str

    def password(self) -> str:
        value = os.environ.get(self.password_env)
        if not value:
            raise ConfigError([f"environment variable {self.password_env} is not set"])
        return value


class LakeConfig(Strict):
    root: str = "/lake"
    bronze: str = "bronze"
    silver: str = "silver"
    gold: str = "gold"
    quarantine: str = "quarantine"

    def path(self, layer: str, table: str) -> str:
        return f"{self.root.rstrip('/')}/{getattr(self, layer)}/{table}"


class SparkConfig(Strict):
    driver_memory: str = "2g"
    shuffle_partitions: int = Field(8, ge=1)
    jdbc_partitions: int = Field(4, ge=1)             # parallel reads of one big table
    jdbc_partition_min_rows: int = Field(100_000, ge=1)  # smaller tables are read in one go
    jdbc_fetch_size: int = Field(10_000, ge=1)


class AppConfig(Strict):
    project: str
    source: SourceDb
    lake: LakeConfig = Field(default_factory=LakeConfig)
    spark: SparkConfig = Field(default_factory=SparkConfig)


# ---------- Loading ----------
def _read_yaml(path: Path) -> dict:
    try:
        with path.open(encoding="utf-8") as handle:
            data = yaml.safe_load(handle)
    except yaml.YAMLError as exc:
        raise ConfigError([f"{path.name}: not valid YAML ({exc})"]) from exc
    if not isinstance(data, dict):
        raise ConfigError([f"{path.name}: expected key/value pairs at the top level"])
    return data


def _problems(path: Path, error: ValidationError) -> list[str]:
    found = []
    for item in error.errors():
        where = ".".join(str(part) for part in item["loc"]) or "(whole file)"
        found.append(f"{path.name}: {where}: {item['msg']}")
    return found


def load_app_config(path: str | Path | None = None) -> AppConfig:
    path = Path(path) if path else CONFIG_DIR / "lakebridge.yaml"
    if not path.exists():
        raise ConfigError([f"{path} does not exist"])
    try:
        return AppConfig.model_validate(_read_yaml(path))
    except ValidationError as exc:
        raise ConfigError(_problems(path, exc)) from exc


def load_table_specs(directory: str | Path | None = None) -> dict[str, TableSpec]:
    directory = Path(directory) if directory else CONFIG_DIR / "tables"
    files = sorted(directory.glob("*.y*ml"))
    if not files:
        raise ConfigError([f"no table specs found in {directory}"])

    specs: dict[str, TableSpec] = {}
    problems: list[str] = []
    for path in files:
        try:
            spec = TableSpec.model_validate(_read_yaml(path))
        except ConfigError as exc:
            problems += exc.problems
            continue
        except ValidationError as exc:
            problems += _problems(path, exc)
            continue
        if spec.table != path.stem:
            problems.append(f"{path.name}: 'table' is '{spec.table}', so the file must be named {spec.table}.yaml")
        if spec.table in specs:
            problems.append(f"{path.name}: table '{spec.table}' is defined twice")
        specs[spec.table] = spec
    if problems:
        raise ConfigError(problems)
    return specs


def load_gold_specs(directory: str | Path | None = None,
                    tables: dict[str, TableSpec] | None = None) -> dict[str, GoldSpec]:
    """Load config/gold/*.yaml. If the table specs are given, every dependency is checked against them."""
    directory = Path(directory) if directory else CONFIG_DIR / "gold"
    if not directory.exists():
        return {}
    specs: dict[str, GoldSpec] = {}
    problems: list[str] = []
    for path in sorted(directory.glob("*.y*ml")):
        try:
            spec = GoldSpec.model_validate(_read_yaml(path))
        except ConfigError as exc:
            problems += exc.problems
            continue
        except ValidationError as exc:
            problems += _problems(path, exc)
            continue
        if spec.name != path.stem:
            problems.append(f"{path.name}: 'name' is '{spec.name}', so the file must be named {spec.name}.yaml")
        if spec.name in specs:
            problems.append(f"{path.name}: gold table '{spec.name}' is defined twice")
        if tables is not None:
            for dependency in spec.depends_on:
                if dependency not in tables:
                    problems.append(f"{path.name}: depends_on '{dependency}' is not a table in config/tables")
        specs[spec.name] = spec
    if problems:
        raise ConfigError(problems)
    return specs
