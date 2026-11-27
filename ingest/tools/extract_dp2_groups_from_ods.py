#!/usr/bin/env python3
"""Extract GROUP_COLUMN_MAP['DP2'] from Object_DP2 ODS (Página1 matrix)."""
from __future__ import annotations

import csv
import json
import re
import sys
import zipfile
import xml.etree.ElementTree as ET
from pathlib import Path

REPO = Path(__file__).resolve().parents[1]
DEFAULT_ODS = Path("/mnt/c/Users/carlo/Downloads/Object_DP2_Full_e_Lite_VALIDACAO.xlsx.ods")
SCHEMA = REPO / "releases/lsst/dp2/schemas/Object.csv"
OUT_JSON = REPO / "releases/lsst/dp2/dp2_object_groups.json"

NS = {
    "table": "urn:oasis:names:tc:opendocument:xmlns:table:1.0",
    "text": "urn:oasis:names:tc:opendocument:xmlns:text:1.0",
}


def cell_text(cell) -> str:
    return "\n".join("".join(n.itertext()) for n in cell.findall(".//text:p", NS)).strip()


def load_matrix(ods_path: Path) -> list[list[str]]:
    with zipfile.ZipFile(ods_path) as z:
        root = ET.fromstring(z.read("content.xml"))
    for table in root.findall(".//table:table", NS):
        rows = []
        for row in table.findall("table:table-row", NS):
            cells = []
            for cell in row.findall("table:table-cell", NS):
                rep = int(cell.get(f"{{{NS['table']}}}number-columns-repeated") or 1)
                if rep > 500:
                    continue
                cells.extend([cell_text(cell)] * rep)
            while cells and cells[-1] == "":
                cells.pop()
            rows.append(cells)
        return rows
    raise SystemExit("no table in ODS")


def parse_groups(rows: list[list[str]]) -> dict[str, list[str]]:
    if not rows or not rows[0]:
        raise SystemExit("empty sheet")
    headers = [h.strip() for h in rows[0]]
    groups: dict[str, list[str]] = {}
    # Inventário de mags derivadas (não criar tabela física):
    # - planilha antiga: "NAO PREENCHIDAS NA INGESTAO"
    # - planilha atual: "GRUPO 34" (duplicata das mags já em grupo12/13)
    skip_headers = {"NAO PREENCHIDAS NA INGESTAO"}
    skip_grupo_nums = {34}
    for col_i, header in enumerate(headers):
        if not header or header in skip_headers:
            continue
        m = re.match(r"GRUPO\s+(\d+)", header, re.I)
        if not m:
            continue
        num = int(m.group(1))
        if num in skip_grupo_nums:
            continue
        key = f"grupo{num:02d}"
        cols = []
        for r in rows[1:]:
            if col_i < len(r):
                v = r[col_i].strip()
                if v:
                    cols.append(v)
        groups[key] = cols

    # Fallback ODS antigo: mags só na coluna inventário → anexar a 12/13
    try:
        ni = headers.index("NAO PREENCHIDAS NA INGESTAO")
    except ValueError:
        ni = None
    if ni is not None:
        for r in rows[1:]:
            if ni >= len(r):
                continue
            v = r[ni].strip()
            if not v:
                continue
            if re.search(r"_psfMag", v):
                tgt = "grupo12"
            elif re.search(r"_cModelMag", v):
                tgt = "grupo13"
            else:
                continue
            if tgt not in groups:
                groups[tgt] = []
            if v not in groups[tgt]:
                groups[tgt].append(v)

    # Chaves de join: objectId + tract primeiro em todo grupo (como DP0)
    for key, cols in groups.items():
        rest = [c for c in cols if c not in ("objectId", "tract")]
        groups[key] = ["objectId", "tract"] + rest
    return dict(sorted(groups.items()))


def load_schema_names() -> set[str]:
    names = set()
    with SCHEMA.open(encoding="utf-8-sig", newline="") as f:
        for row in csv.DictReader(f):
            n = (row.get("Column Name") or "").strip()
            if n:
                names.add(n)
    return names


def main():
    ods = Path(sys.argv[1]) if len(sys.argv) > 1 else DEFAULT_ODS
    rows = load_matrix(ods)
    groups = parse_groups(rows)
    schema = load_schema_names()

    print(
        f"grupo01={len(groups.get('grupo01', []))} "
        f"grupo02={len(groups.get('grupo02', []))} "
        f"ngroups={len(groups)}",
        file=sys.stderr,
    )

    all_cols = []
    for cols in groups.values():
        all_cols.extend(cols)
    uniq = list(dict.fromkeys(all_cols))
    unknown = sorted(c for c in uniq if c not in schema)
    missing = sorted(schema - set(uniq))

    print(f"groups={len(groups)} unique_cols={len(uniq)} schema={len(schema)}", file=sys.stderr)
    if unknown:
        print(f"unknown (not in Object.csv): {len(unknown)}", file=sys.stderr)
        for u in unknown[:30]:
            print(f"  ? {u}", file=sys.stderr)
    if missing:
        print(f"schema cols not in any group: {len(missing)}", file=sys.stderr)

    mags = [c for c in uniq if c.endswith("Mag") or c.endswith("MagErr")]
    print(f"mags in map: {len(mags)}", file=sys.stderr)

    OUT_JSON.write_text(json.dumps(groups, indent=2, ensure_ascii=False) + "\n", encoding="utf-8")
    print(f"wrote {OUT_JSON}", file=sys.stderr)

    # Python snippet for loader (compact one-liner lists)
    print("\n# --- paste into GROUP_COLUMN_MAP['DP2'] ---")
    print("GROUP_COLUMN_MAP['DP2'] = {")
    for key, cols in groups.items():
        inner = ", ".join(json.dumps(c) for c in cols)
        print(f"    {json.dumps(key)}: [ {inner} ],")
    print("}")


if __name__ == "__main__":
    main()
