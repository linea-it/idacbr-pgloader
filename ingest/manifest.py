"""Parse and validate ingest/releases/<survey>/<release>/manifest.yaml (schema_version 1).

Not yet consumed by run.sh — this module is the contract implementation + CLI validation.
"""

from __future__ import annotations

import argparse
import os
import sys
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Literal, Optional

try:
    import yaml
except ImportError as e:  # pragma: no cover
    raise SystemExit(
        "PyYAML é necessário para ler manifests. "
        "Instale com: uv pip install pyyaml  (ou veja ingest/requirements.txt)"
    ) from e

SUPPORTED_SCHEMA_VERSION = 1
LAYOUTS = frozenset({"single", "groups"})
FORMATS = frozenset({"parquet", "csv", "fits"})
# camel = Rubin/LSST: preservar CamelCase no físico + view snake_case
# snake = legado (DES, 2MASS, …): tabela já em snake_case, sem view de tradução
NAMES = frozenset({"camel", "snake"})

Severity = Literal["error", "warning"]


@dataclass(frozen=True)
class Issue:
    severity: Severity
    path: str  # JSON-ish path, e.g. tables.Object.groups.map_file
    message: str

    def __str__(self) -> str:
        return f"{self.severity.upper()}: {self.path}: {self.message}"


@dataclass
class ViewSpec:
    name: str
    normalize_names: bool = True


@dataclass
class Q3cIndex:
    enabled: bool = False
    ra: Optional[str] = None
    dec: Optional[str] = None
    on_group: Optional[str] = None


@dataclass
class BtreeIndex:
    columns: list[str]
    partial_not_null: bool = False


@dataclass
class IndexesSpec:
    q3c: Q3cIndex = field(default_factory=Q3cIndex)
    btree: list[BtreeIndex] = field(default_factory=list)
    mag_bands: list[str] = field(default_factory=list)


@dataclass
class GroupsSpec:
    map_file: str
    tract_from_filename: Optional[str] = None
    max_tracts_per_table: int = 10
    derived_magnitudes: bool = False


@dataclass
class TableSpec:
    name: str
    layout: str
    pk: list[str]
    column_descriptions: str
    names: str = ""  # camel | snake
    physical_table: Optional[str] = None
    view: Optional[ViewSpec] = None
    format: str = "parquet"
    format_options: dict[str, Any] = field(default_factory=dict)
    groups: Optional[GroupsSpec] = None
    indexes: IndexesSpec = field(default_factory=IndexesSpec)
    extras: dict[str, Any] = field(default_factory=dict)


@dataclass
class Manifest:
    schema_version: int
    release: str
    survey: str
    tables: dict[str, TableSpec]
    pg_schema_default: Optional[str] = None
    read_role_slug: Optional[str] = None
    read_role_comment: Optional[str] = None
    source_path: Optional[Path] = None

    @property
    def release_dir(self) -> Optional[Path]:
        return self.source_path.parent if self.source_path else None


def releases_root(repo_root: Optional[Path] = None) -> Path:
    here = Path(__file__).resolve().parent
    return here / "releases" if repo_root is None else Path(repo_root) / "ingest" / "releases"


def manifest_path(survey: str, release: str, root: Optional[Path] = None) -> Path:
    return (root or releases_root()) / survey / release / "manifest.yaml"


def load_manifest(path: Path | str) -> Manifest:
    path = Path(path).resolve()
    if not path.is_file():
        raise FileNotFoundError(f"manifest não encontrado: {path}")
    with path.open(encoding="utf-8") as f:
        raw = yaml.safe_load(f)
    if not isinstance(raw, dict):
        raise ValueError(f"manifest deve ser um mapping YAML: {path}")
    return _parse_manifest(raw, source_path=path)


def load_release(survey: str, release: str, root: Optional[Path] = None) -> Manifest:
    path = manifest_path(survey, release, root=root)
    manifest = load_manifest(path)
    issues = []
    if manifest.survey != survey:
        issues.append(
            f"survey no YAML ({manifest.survey!r}) ≠ diretório ({survey!r})"
        )
    if manifest.release != release:
        issues.append(
            f"release no YAML ({manifest.release!r}) ≠ diretório ({release!r})"
        )
    if issues:
        raise ValueError("; ".join(issues))
    return manifest


def get_table(manifest: Manifest, table: str) -> TableSpec:
    if table not in manifest.tables:
        known = ", ".join(sorted(manifest.tables)) or "(nenhuma)"
        raise KeyError(f"tabela {table!r} ausente em {manifest.survey}/{manifest.release}; disponíveis: {known}")
    return manifest.tables[table]


def resolve_path(manifest: Manifest, relative: str) -> Path:
    if manifest.release_dir is None:
        raise ValueError("manifest sem source_path; não dá para resolver paths relativos")
    return (manifest.release_dir / relative).resolve()


def discover_manifests(root: Optional[Path] = None) -> list[Path]:
    base = root or releases_root()
    if not base.is_dir():
        return []
    return sorted(base.glob("*/*/manifest.yaml"))


def validate_manifest(
    manifest: Manifest,
    *,
    check_paths: bool = True,
    strict_paths: bool = False,
) -> list[Issue]:
    issues: list[Issue] = []

    def err(path: str, msg: str) -> None:
        issues.append(Issue("error", path, msg))

    def warn(path: str, msg: str) -> None:
        issues.append(Issue("warning", path, msg))

    if manifest.schema_version != SUPPORTED_SCHEMA_VERSION:
        err(
            "schema_version",
            f"unsupported {manifest.schema_version}; suportado: {SUPPORTED_SCHEMA_VERSION}",
        )

    if not manifest.survey or not isinstance(manifest.survey, str):
        err("survey", "obrigatório (slug não vazio)")
    if not manifest.release or not isinstance(manifest.release, str):
        err("release", "obrigatório (slug não vazio)")

    if not manifest.tables:
        err("tables", "obrigatório pelo menos uma tabela")

    for tname, table in manifest.tables.items():
        base = f"tables.{tname}"
        if table.layout not in LAYOUTS:
            err(f"{base}.layout", f"deve ser um de {sorted(LAYOUTS)}; got {table.layout!r}")
        if table.format not in FORMATS:
            err(f"{base}.format", f"deve ser um de {sorted(FORMATS)}; got {table.format!r}")

        if table.names and table.names not in NAMES:
            err(f"{base}.names", f"deve ser um de {sorted(NAMES)}; got {table.names!r}")

        if table.layout == "single":
            if not table.physical_table:
                err(f"{base}.physical_table", "obrigatório quando layout=single")
            if table.groups is not None:
                err(f"{base}.groups", "não permitido quando layout=single")
            if not table.names:
                err(
                    f"{base}.names",
                    "obrigatório em layout=single: camel (LSST/Rubin) ou snake (legado)",
                )
            elif table.names == "camel":
                if table.view is None or not table.view.name:
                    err(
                        f"{base}.view",
                        "names=camel exige view (físico CamelCase → consulta snake_case)",
                    )
                elif not table.view.normalize_names:
                    err(
                        f"{base}.view.normalize_names",
                        "names=camel exige normalize_names: true",
                    )
            elif table.names == "snake" and table.view is not None and table.view.normalize_names:
                warn(
                    f"{base}.view.normalize_names",
                    "names=snake: tabela já é snake_case; omitir view ou normalize_names: false",
                )
        elif table.layout == "groups":
            if table.physical_table:
                warn(f"{base}.physical_table", "ignorado quando layout=groups (partições objects_*)")
            if table.groups is None:
                err(f"{base}.groups", "obrigatório quando layout=groups")
            elif not table.groups.map_file:
                err(f"{base}.groups.map_file", "obrigatório quando layout=groups")

        if not table.column_descriptions:
            err(f"{base}.column_descriptions", "obrigatório (path relativo ao manifest)")

        # layout=single: sem PK (só índices). groups: PK (objectId, tract) nas partições.
        if table.layout == "single" and table.pk:
            warn(f"{base}.pk", "layout=single não usa PK; omitir e declarar btree/q3c em indexes")
        if table.layout == "groups" and not table.pk:
            warn(f"{base}.pk", "layout=groups sem pk — esperado [objectId, tract] (partições)")

        if table.view is not None and not table.view.name:
            err(f"{base}.view.name", "não pode ser vazio")

        q3c = table.indexes.q3c
        if q3c.enabled:
            if not q3c.ra or not q3c.dec:
                err(f"{base}.indexes.q3c", "enabled=true exige ra e dec")
            if table.layout == "groups" and not q3c.on_group:
                warn(f"{base}.indexes.q3c.on_group", "recomendado para layout=groups")

        for i, bt in enumerate(table.indexes.btree):
            if not bt.columns:
                err(f"{base}.indexes.btree[{i}].columns", "lista não pode ser vazia")

        if table.format == "csv" and not table.format_options:
            warn(f"{base}.format_options", "format=csv sem format_options (delimiter/compression)")

        if check_paths and manifest.release_dir is not None:
            _check_rel_file(
                issues,
                manifest,
                f"{base}.column_descriptions",
                table.column_descriptions,
                strict=strict_paths,
            )
            if table.groups and table.groups.map_file:
                map_path = resolve_path(manifest, table.groups.map_file)
                _check_rel_file(
                    issues,
                    manifest,
                    f"{base}.groups.map_file",
                    table.groups.map_file,
                    strict=strict_paths,
                )
                if map_path.is_file():
                    _validate_groups_map_file(issues, f"{base}.groups.map_file", map_path)

    return issues


def _check_rel_file(
    issues: list[Issue],
    manifest: Manifest,
    path_label: str,
    relative: str,
    *,
    strict: bool,
) -> None:
    target = resolve_path(manifest, relative)
    if target.is_file():
        return
    msg = f"ficheiro em falta: {relative} (esperado em {target})"
    if strict:
        issues.append(Issue("error", path_label, msg))
    else:
        issues.append(Issue("warning", path_label, msg))


def _validate_groups_map_file(issues: list[Issue], path_label: str, map_path: Path) -> None:
    try:
        with map_path.open(encoding="utf-8") as f:
            raw = yaml.safe_load(f)
    except Exception as e:  # noqa: BLE001
        issues.append(Issue("error", path_label, f"YAML inválido: {e}"))
        return
    if not isinstance(raw, dict):
        issues.append(Issue("error", path_label, "deve ser um mapping YAML"))
        return
    groups = raw.get("groups", raw)
    if not isinstance(groups, dict):
        issues.append(Issue("error", path_label, "chave groups deve ser um mapping"))
        return
    if not groups:
        issues.append(
            Issue(
                "warning",
                path_label,
                "mapa de grupos vazio (placeholder); extrair de GROUP_COLUMN_MAP ainda pendente",
            )
        )


def _parse_manifest(raw: dict[str, Any], *, source_path: Path) -> Manifest:
    tables_raw = raw.get("tables") or {}
    if not isinstance(tables_raw, dict):
        raise ValueError("tables deve ser um mapping")

    tables: dict[str, TableSpec] = {}
    for name, traw in tables_raw.items():
        if not isinstance(traw, dict):
            raise ValueError(f"tables.{name} deve ser um mapping")
        tables[name] = _parse_table(name, traw)

    return Manifest(
        schema_version=int(raw.get("schema_version", -1)),
        release=str(raw.get("release") or ""),
        survey=str(raw.get("survey") or ""),
        tables=tables,
        pg_schema_default=_opt_str(raw.get("pg_schema_default")),
        read_role_slug=_opt_str(raw.get("read_role_slug")),
        read_role_comment=_opt_str(raw.get("read_role_comment")),
        source_path=source_path,
    )


def _parse_table(name: str, raw: dict[str, Any]) -> TableSpec:
    view = None
    if "view" in raw and raw["view"] is not None:
        v = raw["view"]
        if isinstance(v, str):
            view = ViewSpec(name=v)
        elif isinstance(v, dict):
            view = ViewSpec(
                name=str(v.get("name") or ""),
                normalize_names=bool(v.get("normalize_names", True)),
            )
        else:
            raise ValueError(f"tables.{name}.view inválido")

    groups = None
    if "groups" in raw and raw["groups"] is not None:
        g = raw["groups"]
        if not isinstance(g, dict):
            raise ValueError(f"tables.{name}.groups deve ser um mapping")
        groups = GroupsSpec(
            map_file=str(g.get("map_file") or ""),
            tract_from_filename=_opt_str(g.get("tract_from_filename")),
            max_tracts_per_table=int(g.get("max_tracts_per_table", 10)),
            derived_magnitudes=bool(g.get("derived_magnitudes", False)),
        )

    indexes = _parse_indexes(raw.get("indexes") or {})

    pk = raw.get("pk") or []
    if not isinstance(pk, list):
        raise ValueError(f"tables.{name}.pk deve ser uma lista")

    extras = raw.get("extras") or {}
    if extras is None:
        extras = {}
    if not isinstance(extras, dict):
        raise ValueError(f"tables.{name}.extras deve ser um mapping")

    format_options = raw.get("format_options") or {}
    if not isinstance(format_options, dict):
        raise ValueError(f"tables.{name}.format_options deve ser um mapping")

    return TableSpec(
        name=name,
        layout=str(raw.get("layout") or ""),
        names=str(raw.get("names") or "").strip().lower(),
        physical_table=_opt_str(raw.get("physical_table")),
        view=view,
        pk=[str(x) for x in pk],
        format=str(raw.get("format") or "parquet"),
        format_options=format_options,
        column_descriptions=str(raw.get("column_descriptions") or ""),
        groups=groups,
        indexes=indexes,
        extras=extras,
    )


def _parse_indexes(raw: Any) -> IndexesSpec:
    if not isinstance(raw, dict):
        raise ValueError("indexes deve ser um mapping")

    q3c_raw = raw.get("q3c") or {}
    if not isinstance(q3c_raw, dict):
        raise ValueError("indexes.q3c deve ser um mapping")
    q3c = Q3cIndex(
        enabled=bool(q3c_raw.get("enabled", False)),
        ra=_opt_str(q3c_raw.get("ra")),
        dec=_opt_str(q3c_raw.get("dec")),
        on_group=_opt_str(q3c_raw.get("on_group")),
    )

    btree: list[BtreeIndex] = []
    for item in raw.get("btree") or []:
        if not isinstance(item, dict):
            raise ValueError("indexes.btree[] deve ser mapping com columns")
        cols = item.get("columns") or []
        if not isinstance(cols, list):
            raise ValueError("indexes.btree[].columns deve ser lista")
        btree.append(
            BtreeIndex(
                columns=[str(c) for c in cols],
                partial_not_null=bool(item.get("partial_not_null", False)),
            )
        )

    mag_bands = raw.get("mag_bands") or []
    if not isinstance(mag_bands, list):
        raise ValueError("indexes.mag_bands deve ser lista")

    return IndexesSpec(
        q3c=q3c,
        btree=btree,
        mag_bands=[str(b) for b in mag_bands],
    )


def _opt_str(value: Any) -> Optional[str]:
    if value is None:
        return None
    s = str(value).strip()
    return s or None


def loader_flags_from_table(manifest: Manifest, table: TableSpec) -> dict[str, Any]:
    """Mapa de flags alinhado ao load_parquet / run.sh (para integração futura)."""
    flags: dict[str, Any] = {
        "layout": table.layout,
        "names": table.names or None,
        "schema_name": manifest.pg_schema_default,
        "view_name": table.view.name if table.view else None,
        "view_normalize_names": (
            table.view.normalize_names if table.view else table.names != "snake"
        ),
        "column_descriptions": (
            str(resolve_path(manifest, table.column_descriptions))
            if manifest.release_dir
            else table.column_descriptions
        ),
        "q3c_ra_col": table.indexes.q3c.ra,
        "q3c_dec_col": table.indexes.q3c.dec,
        "btree_columns": ",".join(
            c for bt in table.indexes.btree for c in bt.columns
        )
        or None,
        "mag_index_bands": ",".join(table.indexes.mag_bands) or None,
    }
    if table.layout == "single":
        flags["table_name"] = table.physical_table
    else:
        flags["table_name"] = None
        if table.groups:
            flags["groups_map_file"] = (
                str(resolve_path(manifest, table.groups.map_file))
                if manifest.release_dir
                else table.groups.map_file
            )
            flags["max_tracts_per_table"] = table.groups.max_tracts_per_table
            flags["derived_magnitudes"] = table.groups.derived_magnitudes
            flags["tract_from_filename"] = table.groups.tract_from_filename
    return flags


def _print_issues(issues: Iterable[Issue]) -> None:
    for issue in issues:
        print(issue, file=sys.stderr if issue.severity == "error" else sys.stdout)


def main(argv: Optional[list[str]] = None) -> int:
    parser = argparse.ArgumentParser(
        description="Validate manifests under ingest/releases/<survey>/<release>/",
    )
    parser.add_argument(
        "paths",
        nargs="*",
        help="manifest.yaml files (default: discover every file under ingest/releases/)",
    )
    parser.add_argument(
        "--survey",
        help="With --release, load one release",
    )
    parser.add_argument("--release", help="With --survey, load one release")
    parser.add_argument(
        "--table",
        help="Print loader flags for this table (after validation)",
    )
    parser.add_argument(
        "--strict",
        action="store_true",
        help="Missing paths (CSV/map) are errors",
    )
    parser.add_argument(
        "--no-path-check",
        action="store_true",
        help="Validate YAML structure only (do not check referenced files)",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=None,
        help="ingest/releases root (default: next to this package)",
    )
    args = parser.parse_args(argv)

    root = args.root or releases_root()
    paths: list[Path] = []
    if args.survey and args.release:
        paths = [manifest_path(args.survey, args.release, root=root)]
    elif args.paths:
        paths = [Path(p) for p in args.paths]
    else:
        paths = discover_manifests(root)

    if not paths:
        print(f"Nenhum manifest encontrado sob {root}", file=sys.stderr)
        return 2

    any_error = False
    for path in paths:
        print(f"==> {path}")
        try:
            if args.survey and args.release:
                manifest = load_release(args.survey, args.release, root=root)
            else:
                manifest = load_manifest(path)
                # Se o path está sob survey/release, confere coerência
                try:
                    rel = path.resolve().relative_to(root.resolve())
                    parts = rel.parts
                    if len(parts) >= 3 and parts[-1] == "manifest.yaml":
                        survey_dir, release_dir = parts[0], parts[1]
                        if manifest.survey != survey_dir or manifest.release != release_dir:
                            print(
                                f"ERROR: path: survey/release no YAML "
                                f"({manifest.survey}/{manifest.release}) ≠ dirs "
                                f"({survey_dir}/{release_dir})",
                                file=sys.stderr,
                            )
                            any_error = True
                except ValueError:
                    pass
        except Exception as e:  # noqa: BLE001
            print(f"ERROR: load: {e}", file=sys.stderr)
            any_error = True
            continue

        issues = validate_manifest(
            manifest,
            check_paths=not args.no_path_check,
            strict_paths=args.strict,
        )
        _print_issues(issues)
        if any(i.severity == "error" for i in issues):
            any_error = True
        else:
            n_warn = sum(1 for i in issues if i.severity == "warning")
            print(
                f"OK structure survey={manifest.survey} release={manifest.release} "
                f"tables={len(manifest.tables)}"
                + (f" warnings={n_warn}" if n_warn else "")
            )

        if args.table:
            try:
                tspec = get_table(manifest, args.table)
            except KeyError as e:
                print(f"ERROR: {e}", file=sys.stderr)
                any_error = True
            else:
                flags = loader_flags_from_table(manifest, tspec)
                print(f"-- table {args.table} loader flags --")
                for k, v in flags.items():
                    if v is not None:
                        print(f"  {k}={v}")

    return 1 if any_error else 0


if __name__ == "__main__":
    raise SystemExit(main())
