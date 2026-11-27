#!/usr/bin/env python3
"""Amostra magnitudes derivadas de um Parquet DP2 para cruzar com TAP Rubin.

Usa as mesmas fórmulas provisórias do loader (branch feature/dp2-derived-magnitudes):
  mag    = -2.5 * log10(flux_nJy) + 31.4   (flux > 0)
  magErr = 1.0857362 * fluxErr / flux      (flux > 0)

Exemplo:
  uv run ingest/validate_dp2_magnitudes_sample.py \\
    /data/dtn/lsst/download/dp2/Object/object_10053_....parq -n 15
"""
from __future__ import annotations

import argparse
import sys

import duckdb

AB_MAG_ZP = 31.4
AB_MAG_ERR_FACTOR = 1.0857362
BANDS = ("u", "g", "r", "i", "z", "y")


def build_sample_sql(band: str, kind: str, limit: int) -> str:
    flux = f"{band}_{kind}Flux"
    flux_err = f"{flux}Err"
    mag = f"{band}_{kind}Mag"
    mag_err = f"{band}_{kind}MagErr"
    return f"""
SELECT
  objectId,
  tract,
  {flux},
  {flux_err},
  CASE WHEN {flux} > 0 THEN -2.5 * log10({flux}) + {AB_MAG_ZP} END AS {mag},
  CASE WHEN {flux} > 0 THEN {AB_MAG_ERR_FACTOR} * {flux_err} / {flux} END AS {mag_err}
FROM read_parquet(?, compression='none')
WHERE {flux} IS NOT NULL AND {flux} > 0
ORDER BY random()
LIMIT {int(limit)}
"""


def main() -> int:
    parser = argparse.ArgumentParser(description="Sample derived DP2 magnitudes against TAP")
    parser.add_argument("parquet", help="Path to a .parq/.parquet file")
    parser.add_argument("-n", type=int, default=20, help="Rows in the sample (default 20)")
    parser.add_argument("--band", default="g", choices=BANDS)
    parser.add_argument("--kind", default="psf", choices=("psf", "cModel"))
    args = parser.parse_args()

    sql = build_sample_sql(args.band, args.kind, args.n)
    con = duckdb.connect()
    df = con.execute(sql, [args.parquet]).fetchdf()
    if df.empty:
        print("Nenhuma linha com flux > 0 na amostra.", file=sys.stderr)
        return 1

    print(df.to_csv(sep="\t", index=False))

    mag = f"{args.band}_{args.kind}Mag"
    mag_err = f"{args.band}_{args.kind}MagErr"
    flux = f"{args.band}_{args.kind}Flux"
    flux_err = f"{flux}Err"
    ids = ",".join(str(int(x)) for x in df["objectId"].head(min(10, len(df))))

    print("\n# Sugestão ADQL (TAP DP2 — tabela Object, 1248 cols):", file=sys.stderr)
    print(
        f"SELECT objectId, {mag}, {mag_err}, {flux}, {flux_err}\n"
        f"FROM Object\n"
        f"WHERE objectId IN ({ids})",
        file=sys.stderr,
    )
    print(
        "\n# Alternativa: comparar flux→mag calculado no TAP:\n"
        f"SELECT objectId, scisql_nanojanskyToAbMag({flux}) AS tap_{mag},\n"
        f"       scisql_nanojanskyToAbMagSigma({flux}, {flux_err}) AS tap_{mag_err},\n"
        f"       {mag}, {mag_err}, {flux}, {flux_err}\n"
        f"FROM Object WHERE objectId IN ({ids})",
        file=sys.stderr,
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
