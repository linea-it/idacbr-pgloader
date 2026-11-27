import duckdb
import os
import csv
import json
import concurrent.futures
import time
import sys
import shutil
import argparse
import re
import threading
import psycopg2 as psycopg
#import psycopg

PG_CONN = None
SCHEMA_NAME = None
TABLE_NAME = None
DATA_DIR = None
MAX_WORKERS = None
ROUTE_BY_TRACT = True
USE_INSERT_GROUPS = True
GROUPS_FLAT = False  # layout=groups_flat: uma tabela por grupo, sem LIST(tract)
ID_TRANSFORM = 'none'  # none | negate | pow_base
ID_BASE = 1
COLUMN_DESCRIPTIONS = {}  # { column_name: description }
# Ingestão: errors | success | all — console + JSONL; failed_files.txt sempre se houver falha
INGEST_LOG_LEVEL = 'errors'
INGEST_REPORT_DIR = None
_INGEST_LOG_LOCK = threading.Lock()
# Progresso parcial (uma linha): done/total ok=… fail=…
_INGEST_PROGRESS = {"total": 0, "done": 0, "ok": 0, "fail": 0}
# layout=single: parquet (default) | fits; names camel|snake (snake = rename na carga FITS)
INPUT_FORMAT = "parquet"
FITS_HDU = 1
COLUMN_NAMES_MODE = "camel"  # camel = nomes do arquivo; snake = camel_to_snake nas cols FITS
_PARQUET_EXTS = (".parq", ".parquet")
_FITS_EXTS = (".fits", ".fit")


def input_extensions(fmt=None):
    f = (fmt or INPUT_FORMAT or "parquet").lower()
    if f == "fits":
        return _FITS_EXTS
    return _PARQUET_EXTS


def list_input_files(data_dir, fmt=None):
    """Lista arquivos do format sob data_dir (recursivo: ex. visit_summary/{u,g,r,…}/)."""
    exts = input_extensions(fmt)
    out = []
    for root, _dirs, files in os.walk(data_dir):
        for f in files:
            if f.lower().endswith(exts):
                full = os.path.join(root, f)
                out.append(os.path.relpath(full, data_dir))
    return out


def listed_input_name(data_dir, name):
    """Nome relativo como list_input_files devolve.

    Aceita o basename, um caminho relativo a DATA_DIR, ou o absoluto do
    arquivo dentro de DATA_DIR. Não resolve symlink do arquivo: o nome
    listado é o que está no diretório.
    """
    raw = os.fspath(name).strip()
    if not raw:
        return raw
    root = os.path.normpath(data_dir)
    path = os.path.normpath(raw)
    rel = os.path.relpath(path, root) if os.path.isabs(path) else path
    if rel == os.pardir or rel.startswith(os.pardir + os.sep):
        return path
    return rel


def _fits_schema_probe_paths(data_dir):
    """Um FITS representativo por subdir de 1º nível (+ raiz) para union de schema.

    visit_summary vem em data_dir/{u,g,r,i,z,y}/…; bandas podem diferir
    (ex. y sem wcsSkypixId). Evita CREATE TABLE a partir de um único arquivo estreito.
    """
    files = sorted(list_input_files(data_dir, "fits"))
    if not files:
        return []
    chosen = {}
    for rel in files:
        parts = rel.replace("\\", "/").split("/")
        key = parts[0] if len(parts) > 1 else "_root"
        if key not in chosen:
            chosen[key] = os.path.join(data_dir, rel)
    return list(chosen.values())


def _union_fits_empty_dataframe(paths, hdu):
    """DataFrame vazio com o union ordenado das colunas dos FITS em paths."""
    try:
        import pandas as pd
    except ImportError as e:
        raise SystemExit(
            "format=fits exige pandas. Instale com: uv pip install astropy pandas"
        ) from e
    ordered = []
    seen = set()
    dtypes = {}
    for path in paths:
        df = load_fits_dataframe(path, hdu)
        for c in df.columns:
            if c not in seen:
                seen.add(c)
                ordered.append(c)
                dtypes[c] = df[c].dtype
    if not ordered:
        raise ValueError("nenhuma coluna nos FITS de probe")
    return pd.DataFrame({c: pd.Series(dtype=dtypes[c]) for c in ordered})


_FITS_READ_LOCK = threading.Lock()


def load_fits_dataframe(path, hdu):
    """Lê HDU BINTABLE de um FITS (Astropy) → pandas DataFrame para DuckDB.register.

    - Decodifica colunas bytes → str
    - Expande colunas multidimensionais (ex. raCorners[4]) em colunas escalares *_0..
      para o attach Postgres/DuckDB (arrays PG via DuckDB são frágeis).
    - Lock global: Astropy/units não é thread-safe sob Table.read paralelo
      (RuntimeError: dictionary changed size during iteration).
    """
    try:
        from astropy.table import Table
        import numpy as np
        import warnings
    except ImportError as e:
        raise SystemExit(
            "format=fits exige astropy. Instale com: uv pip install astropy pandas"
        ) from e

    with _FITS_READ_LOCK:
        with warnings.catch_warnings():
            # UnitsWarning: 'degree'/'second' nos headers LSST — ruído inofensivo
            warnings.filterwarnings("ignore", module=r"astropy\.units\..*")
            warnings.filterwarnings("ignore", message=".*did not parse as fits unit.*")
            warnings.filterwarnings("ignore", category=UserWarning)
            table = Table.read(path, hdu=hdu)

        # Duas fases: não mutar a Table enquanto itera colnames
        expansions = []
        for name in list(table.colnames):
            col = table[name]
            shape = getattr(col, "shape", ())
            if len(shape) >= 2:
                n_extra = int(np.prod(shape[1:]))
                flat = np.asarray(col).reshape(int(shape[0]), n_extra)
                expansions.append((name, flat, n_extra))
        for name, flat, n_extra in expansions:
            for i in range(n_extra):
                table[f"{name}_{i}"] = flat[:, i]
            table.remove_column(name)

        df = table.to_pandas()

    for col in list(df.columns):
        if df[col].dtype == object and len(df) > 0:
            sample = df[col].iloc[0]
            if isinstance(sample, (bytes, bytearray)):
                df[col] = df[col].map(
                    lambda x: x.decode("utf-8", errors="replace")
                    if isinstance(x, (bytes, bytearray))
                    else x
                )
    if (COLUMN_NAMES_MODE or "camel").lower() == "snake":
        df = _dataframe_columns_to_snake(df)
    return df


def _dataframe_columns_to_snake(df):
    """Renomeia colunas CamelCase → snake_case (sem colisões silenciosas)."""
    rename = {}
    seen = {}
    for c in df.columns:
        s = camel_to_snake(str(c))
        if s in seen and seen[s] != c:
            raise ValueError(
                f"Colisão ao normalizar para snake_case: {seen[s]!r} e {c!r} → {s!r}"
            )
        seen[s] = c
        if s != c:
            rename[c] = s
    if rename:
        df = df.rename(columns=rename)
    return df


# Cache das colunas físicas do destino (layout single) — preenchido sob lock.
_DEST_COLS_CACHE = None
_DEST_COLS_LOCK = threading.Lock()


def _get_dest_table_columns():
    """Colunas de SCHEMA.TABLE na ordem física (cacheadas por processo)."""
    global _DEST_COLS_CACHE
    with _DEST_COLS_LOCK:
        if _DEST_COLS_CACHE is None:
            _DEST_COLS_CACHE = _fetch_pg_table_columns(PG_CONN, SCHEMA_NAME, TABLE_NAME)
        return list(_DEST_COLS_CACHE)


def _aligned_insert_select_sql(src_relation, dest_cols, src_cols):
    """Monta INSERT…SELECT alinhado: colunas faltantes → NULL; extras no src ignoradas.

    Necessário para FITS com schema variável entre arquivos (ex. flags 1 vs 2 elems).
    """
    src_set = set(src_cols)
    select_parts = []
    for c in dest_cols:
        q = _pg_quote_ident(c)
        if c in src_set:
            select_parts.append(f"{q}")
        else:
            select_parts.append(f"NULL AS {q}")
    cols_sql = ", ".join(_pg_quote_ident(c) for c in dest_cols)
    select_sql = ", ".join(select_parts)
    return (
        f'insert into postgres_db.{SCHEMA_NAME}."{TABLE_NAME}" ({cols_sql}) '
        f"select {select_sql} from {src_relation}"
    )


def duck_source_sql_or_register(con, file_path, relation_name="input_src"):
    """Retorna expressão SQL legível pelo DuckDB (parquet) ou registra FITS e devolve o nome.

    Parquet: ``read_parquet('path', compression='none')``
    FITS: registra DataFrame como ``relation_name`` e devolve esse identificador.
    """
    fmt = (INPUT_FORMAT or "parquet").lower()
    if fmt == "fits":
        df = load_fits_dataframe(file_path, FITS_HDU)
        con.register(relation_name, df)
        return relation_name
    if fmt != "parquet":
        raise ValueError(f"format não suportado: {fmt!r} (use parquet|fits)")
    safe = file_path.replace("'", "''")
    return f"read_parquet('{safe}', compression='none')"

# Default schema CSV per DP (column descriptions for COMMENT ON COLUMN)
_RELEASES_DIR = os.path.join(os.path.dirname(__file__), 'releases')
DP_COLUMN_DESCRIPTION_FILES = {
    # Defaults por mapa de grupos (layout=groups). Single: passar --column-descriptions / INI.
    'DP2': os.path.join(_RELEASES_DIR, 'lsst', 'dp2', 'schemas', 'Object.csv'),
}

def extract_tract_from_filename(filename):
    """Extrai o tract do nome do arquivo.

    Ordem de prioridade:
    1) ``tract_<n>`` — padrão DP0 / DP1_MOCK (ex.: ``..._tract_0001_...``)
    2) ``object_<n>`` — padrão DP2 (ex.: ``object_10053_lsst_cells_...parq``)

    Aceita tracts com 1+ dígitos; valores com menos de 4 dígitos são zero-padded.
    """
    m = list(re.finditer(r"(?:^|_)tract_(\d+)", filename))
    if not m:
        m = list(re.finditer(r"(?:^|_)object_(\d+)", filename))
    if not m:
        return None
    tract_num = m[-1].group(1)
    return tract_num.zfill(4) if len(tract_num) < 4 else tract_num


def build_tract_table_map_from_files(max_per_table: int = 10):
    """
    Scans DATA_DIR for parquet filenames with an extractable tract and builds
    a mapping { 'TRACT': 'objects_YYY' } assigning tracts in ascending order
    to tables with at most `max_per_table` tracts per base table.

    Tract patterns: ``tract_<n>`` (DP0/DP1) or ``object_<n>`` (DP2).
    - Sorts them numerically, preserves padding in keys from extract_tract_from_filename.
    - Distributes them sequentially across bases: objects_001, objects_002, ...
    """
    if not DATA_DIR or not os.path.isdir(DATA_DIR):
        # Fallback to previous static behavior (up to 5000), in case DATA_DIR is not set yet
        return {f"{i:04d}": f"objects_{((i-1)//max_per_table)+1:03d}" for i in range(1, 5000 + 1)}

    tract_set = set()
    files = os.listdir(DATA_DIR)
    for fname in files:
        tract = extract_tract_from_filename(fname)
        if tract:
            tract_set.add(tract)

    if not tract_set:
        # No tracts found; keep a tiny default just to avoid empty map
        return {}

    tracts_sorted = sorted(tract_set, key=lambda x: int(x))
    tract_map = {}
    for idx, tract in enumerate(tracts_sorted, start=1):
        base_idx = (idx - 1) // max_per_table + 1
        tract_map[tract] = f"objects_{base_idx:03d}"
    return tract_map

TRACT_TABLE_MAP = build_tract_table_map_from_files(max_per_table=10)
GROUP_COLUMN_MAP = {}

GROUP_COLUMN_MAP['DP0'] = {
        'grupo00': [ "objectId", "coord_dec", "coord_ra", "detect_isPrimary", "patch", "tract", "refBand", "refExtendedness" ],
        'grupo01': [ "objectId", "tract", "deblend_nChild", "deblend_skipped", "detect_fromBlend", "detect_isDeblendedModelSource", "detect_isDeblendedSource", "detect_isIsolated", "detect_isPatchInner", "detect_isTractInner", "footprintArea", "g_extendedness", "g_extendedness_flag", "i_extendedness", "i_extendedness_flag", "parentObjectId", "r_extendedness", "r_extendedness_flag", "shape_flag", "shape_xx", "shape_xy", "shape_yy", "sky_object", "skymap", "u_extendedness", "u_extendedness_flag", "y_extendedness", "y_extendedness_flag", "z_extendedness", "z_extendedness_flag" ],
        'grupo02': [ "objectId", "tract", "g_cModel_flag", "g_cModel_flag_apCorr", "g_cModelFlux", "g_cModelFlux_inner", "g_cModelFluxErr", "i_cModel_flag", "i_cModel_flag_apCorr", "i_cModelFlux", "i_cModelFlux_inner", "i_cModelFluxErr", "r_cModel_flag", "r_cModel_flag_apCorr", "r_cModelFlux", "r_cModelFlux_inner", "r_cModelFluxErr", "u_cModel_flag", "u_cModel_flag_apCorr", "u_cModelFlux", "u_cModelFlux_inner", "u_cModelFluxErr", "y_cModel_flag", "y_cModel_flag_apCorr", "y_cModelFlux", "y_cModelFlux_inner", "y_cModelFluxErr", "z_cModel_flag", "z_cModel_flag_apCorr", "z_cModelFlux", "z_cModelFlux_inner", "z_cModelFluxErr" ],
        'grupo03': [ "objectId", "tract", "g_free_cModelFlux", "g_free_cModelFlux_flag", "g_free_cModelFlux_inner", "g_free_cModelFluxErr", "i_free_cModelFlux", "i_free_cModelFlux_flag", "i_free_cModelFlux_inner", "i_free_cModelFluxErr", "r_free_cModelFlux", "r_free_cModelFlux_flag", "r_free_cModelFlux_inner", "r_free_cModelFluxErr", "u_free_cModelFlux", "u_free_cModelFlux_flag", "u_free_cModelFlux_inner", "u_free_cModelFluxErr", "y_free_cModelFlux", "y_free_cModelFlux_flag", "y_free_cModelFlux_inner", "y_free_cModelFluxErr", "z_free_cModelFlux", "z_free_cModelFlux_flag", "z_free_cModelFlux_inner", "z_free_cModelFluxErr" ],
        'grupo04': [ "objectId", "tract", "g_psfFlux", "g_psfFlux_area", "g_psfFlux_flag", "g_psfFlux_flag_apCorr", "g_psfFlux_flag_edge", "g_psfFlux_flag_noGoodPixels", "g_psfFluxErr", "i_psfFlux", "i_psfFlux_area", "i_psfFlux_flag", "i_psfFlux_flag_apCorr", "i_psfFlux_flag_edge", "i_psfFlux_flag_noGoodPixels", "i_psfFluxErr", "r_psfFlux", "r_psfFlux_area", "r_psfFlux_flag", "r_psfFlux_flag_apCorr", "r_psfFlux_flag_edge", "r_psfFlux_flag_noGoodPixels", "r_psfFluxErr", "u_psfFlux", "u_psfFlux_area", "u_psfFlux_flag", "u_psfFlux_flag_apCorr", "u_psfFlux_flag_edge", "u_psfFlux_flag_noGoodPixels", "u_psfFluxErr", "y_psfFlux", "y_psfFlux_area", "y_psfFlux_flag", "y_psfFlux_flag_apCorr", "y_psfFlux_flag_edge", "y_psfFlux_flag_noGoodPixels", "y_psfFluxErr", "z_psfFlux", "z_psfFlux_area", "z_psfFlux_flag", "z_psfFlux_flag_apCorr", "z_psfFlux_flag_edge", "z_psfFlux_flag_noGoodPixels", "z_psfFluxErr" ],
        'grupo05': [ "objectId", "tract", "g_free_psfFlux", "g_free_psfFlux_flag", "g_free_psfFluxErr", "i_free_psfFlux", "i_free_psfFlux_flag", "i_free_psfFluxErr", "r_free_psfFlux", "r_free_psfFlux_flag", "r_free_psfFluxErr", "u_free_psfFlux", "u_free_psfFlux_flag", "u_free_psfFluxErr", "y_free_psfFlux", "y_free_psfFlux_flag", "y_free_psfFluxErr", "z_free_psfFlux", "z_free_psfFlux_flag", "z_free_psfFluxErr" ],
        'grupo06': [ "objectId", "tract", "g_bdE1", "g_bdE2", "g_bdReB", "g_bdReD", "i_bdE1", "i_bdE2", "i_bdReB", "i_bdReD", "r_bdE1", "r_bdE2", "r_bdReB", "r_bdReD", "u_bdE1", "u_bdE2", "u_bdReB", "u_bdReD", "y_bdE1", "y_bdE2", "y_bdReB", "y_bdReD", "z_bdE1", "z_bdE2", "z_bdReB", "z_bdReD" ],
        'grupo07': [ "objectId", "tract", "g_gaap0p5Flux", "g_gaap0p5Flux_flag_bigPsf", "g_gaap0p5FluxErr", "i_gaap0p5Flux", "i_gaap0p5Flux_flag_bigPsf", "i_gaap0p5FluxErr", "r_gaap0p5Flux", "r_gaap0p5Flux_flag_bigPsf", "r_gaap0p5FluxErr", "u_gaap0p5Flux", "u_gaap0p5Flux_flag_bigPsf", "u_gaap0p5FluxErr", "y_gaap0p5Flux", "y_gaap0p5Flux_flag_bigPsf", "y_gaap0p5FluxErr", "z_gaap0p5Flux", "z_gaap0p5Flux_flag_bigPsf", "z_gaap0p5FluxErr" ],
        'grupo08': [ "objectId", "tract", "g_gaap0p7Flux", "g_gaap0p7Flux_flag_bigPsf", "g_gaap0p7FluxErr", "i_gaap0p7Flux", "i_gaap0p7Flux_flag_bigPsf", "i_gaap0p7FluxErr", "r_gaap0p7Flux", "r_gaap0p7Flux_flag_bigPsf", "r_gaap0p7FluxErr", "u_gaap0p7Flux", "u_gaap0p7Flux_flag_bigPsf", "u_gaap0p7FluxErr", "y_gaap0p7Flux", "y_gaap0p7Flux_flag_bigPsf", "y_gaap0p7FluxErr", "z_gaap0p7Flux", "z_gaap0p7Flux_flag_bigPsf", "z_gaap0p7FluxErr" ],
        'grupo09': [ "objectId", "tract", "g_gaap1p0Flux", "g_gaap1p0Flux_flag_bigPsf", "g_gaap1p0FluxErr", "i_gaap1p0Flux", "i_gaap1p0Flux_flag_bigPsf", "i_gaap1p0FluxErr", "r_gaap1p0Flux", "r_gaap1p0Flux_flag_bigPsf", "r_gaap1p0FluxErr", "u_gaap1p0Flux", "u_gaap1p0Flux_flag_bigPsf", "u_gaap1p0FluxErr", "y_gaap1p0Flux", "y_gaap1p0Flux_flag_bigPsf", "y_gaap1p0FluxErr", "z_gaap1p0Flux", "z_gaap1p0Flux_flag_bigPsf", "z_gaap1p0FluxErr" ],
        'grupo10': [ "objectId", "tract", "g_gaap1p5Flux", "g_gaap1p5Flux_flag_bigPsf", "g_gaap1p5FluxErr", "i_gaap1p5Flux", "i_gaap1p5Flux_flag_bigPsf", "i_gaap1p5FluxErr", "r_gaap1p5Flux", "r_gaap1p5Flux_flag_bigPsf", "r_gaap1p5FluxErr", "u_gaap1p5Flux", "u_gaap1p5Flux_flag_bigPsf", "u_gaap1p5FluxErr", "y_gaap1p5Flux", "y_gaap1p5Flux_flag_bigPsf", "y_gaap1p5FluxErr", "z_gaap1p5Flux", "z_gaap1p5Flux_flag_bigPsf", "z_gaap1p5FluxErr" ],
        'grupo11': [ "objectId", "tract", "g_gaap2p5Flux", "g_gaap2p5Flux_flag_bigPsf", "g_gaap2p5FluxErr", "i_gaap2p5Flux", "i_gaap2p5Flux_flag_bigPsf", "i_gaap2p5FluxErr", "r_gaap2p5Flux", "r_gaap2p5Flux_flag_bigPsf", "r_gaap2p5FluxErr", "u_gaap2p5Flux", "u_gaap2p5Flux_flag_bigPsf", "u_gaap2p5FluxErr", "y_gaap2p5Flux", "y_gaap2p5Flux_flag_bigPsf", "y_gaap2p5FluxErr", "z_gaap2p5Flux", "z_gaap2p5Flux_flag_bigPsf", "z_gaap2p5FluxErr" ],
        'grupo12': [ "objectId", "tract", "g_gaap3p0Flux", "g_gaap3p0Flux_flag_bigPsf", "g_gaap3p0FluxErr", "i_gaap3p0Flux", "i_gaap3p0Flux_flag_bigPsf", "i_gaap3p0FluxErr", "r_gaap3p0Flux", "r_gaap3p0Flux_flag_bigPsf", "r_gaap3p0FluxErr", "u_gaap3p0Flux", "u_gaap3p0Flux_flag_bigPsf", "u_gaap3p0FluxErr", "y_gaap3p0Flux", "y_gaap3p0Flux_flag_bigPsf", "y_gaap3p0FluxErr", "z_gaap3p0Flux", "z_gaap3p0Flux_flag_bigPsf", "z_gaap3p0FluxErr" ],
        'grupo13': [ "objectId", "tract", "g_gaapFlux_flag", "g_gaapFlux_flag_edge", "g_gaapFlux_flag_gaussianization", "i_gaapFlux_flag", "i_gaapFlux_flag_edge", "i_gaapFlux_flag_gaussianization", "r_gaapFlux_flag", "r_gaapFlux_flag_edge", "r_gaapFlux_flag_gaussianization", "u_gaapFlux_flag", "u_gaapFlux_flag_edge", "u_gaapFlux_flag_gaussianization", "y_gaapFlux_flag", "y_gaapFlux_flag_edge", "y_gaapFlux_flag_gaussianization", "z_gaapFlux_flag", "z_gaapFlux_flag_edge", "z_gaapFlux_flag_gaussianization" ],
        'grupo14': [ "objectId", "tract", "g_gaapOptimalFlux", "g_gaapOptimalFlux_flag_bigPsf", "g_gaapOptimalFluxErr", "i_gaapOptimalFlux", "i_gaapOptimalFlux_flag_bigPsf", "i_gaapOptimalFluxErr", "r_gaapOptimalFlux", "r_gaapOptimalFlux_flag_bigPsf", "r_gaapOptimalFluxErr", "u_gaapOptimalFlux", "u_gaapOptimalFlux_flag_bigPsf", "u_gaapOptimalFluxErr", "y_gaapOptimalFlux", "y_gaapOptimalFlux_flag_bigPsf", "y_gaapOptimalFluxErr", "z_gaapOptimalFlux", "z_gaapOptimalFlux_flag_bigPsf", "z_gaapOptimalFluxErr" ],
        'grupo15': [ "objectId", "tract", "g_gaapPsfFlux", "g_gaapPsfFluxErr", "i_gaapPsfFlux", "i_gaapPsfFluxErr", "r_gaapPsfFlux", "r_gaapPsfFluxErr", "u_gaapPsfFlux", "u_gaapPsfFluxErr", "y_gaapPsfFlux", "y_gaapPsfFluxErr", "z_gaapPsfFlux", "z_gaapPsfFluxErr" ],
}

GROUP_COLUMN_MAP['DP1_MOCK'] = {
        #'grupo00': [ "objectId /*% (pow(10,floor(log(objectId::bigint))))::bigint as objectId */", "coord_dec", "coord_ra", "detect_isPrimary", "patch", "tract", "refBand", "refExtendedness" ],
        'grupo00': [ "objectId", "coord_dec", "coord_ra", "patch", "tract", "refBand", "refExtendedness" ],
        # 'grupo01': [ "objectId /*% (pow(10,floor(log(objectId::bigint))))::bigint as objectId */", "deblend_nChild", "deblend_skipped", "detect_fromBlend", "detect_isDeblendedModelSource", "detect_isDeblendedSource", "detect_isIsolated", "detect_isPatchInner", "detect_isTractInner", "footprintArea", "g_extendedness", "g_extendedness_flag", "i_extendedness", "i_extendedness_flag", "parentObjectId", "r_extendedness", "r_extendedness_flag", "shape_flag", "shape_xx", "shape_xy", "shape_yy", "sky_object", "skymap", "u_extendedness", "u_extendedness_flag", "y_extendedness", "y_extendedness_flag", "z_extendedness", "z_extendedness_flag" ],
        'grupo01': [ "objectId", "tract", "deblend_nChild", "deblend_skipped", "detect_fromBlend", "detect_isDeblendedModelSource", "detect_isIsolated", "footprintArea", "g_extendedness", "g_extendedness_flag", "i_extendedness", "i_extendedness_flag", "parentObjectId", "r_extendedness", "r_extendedness_flag", "shape_flag", "shape_xx", "shape_xy", "shape_yy", "u_extendedness", "u_extendedness_flag", "y_extendedness", "y_extendedness_flag", "z_extendedness", "z_extendedness_flag" ],
        'grupo02': [ "objectId", "tract", "g_cModel_flag", "g_cModel_flag_apCorr", "g_cModelFlux", "g_cModelFlux_inner", "g_cModelFluxErr", "i_cModel_flag", "i_cModel_flag_apCorr", "i_cModelFlux", "i_cModelFlux_inner", "i_cModelFluxErr", "r_cModel_flag", "r_cModel_flag_apCorr", "r_cModelFlux", "r_cModelFlux_inner", "r_cModelFluxErr", "u_cModel_flag", "u_cModel_flag_apCorr", "u_cModelFlux", "u_cModelFlux_inner", "u_cModelFluxErr", "y_cModel_flag", "y_cModel_flag_apCorr", "y_cModelFlux", "y_cModelFlux_inner", "y_cModelFluxErr", "z_cModel_flag", "z_cModel_flag_apCorr", "z_cModelFlux", "z_cModelFlux_inner", "z_cModelFluxErr" ],
        'grupo03': [ "objectId", "tract", "g_free_cModelFlux", "g_free_cModelFlux_flag", "g_free_cModelFlux_inner", "g_free_cModelFluxErr", "i_free_cModelFlux", "i_free_cModelFlux_flag", "i_free_cModelFlux_inner", "i_free_cModelFluxErr", "r_free_cModelFlux", "r_free_cModelFlux_flag", "r_free_cModelFlux_inner", "r_free_cModelFluxErr", "u_free_cModelFlux", "u_free_cModelFlux_flag", "u_free_cModelFlux_inner", "u_free_cModelFluxErr", "y_free_cModelFlux", "y_free_cModelFlux_flag", "y_free_cModelFlux_inner", "y_free_cModelFluxErr", "z_free_cModelFlux", "z_free_cModelFlux_flag", "z_free_cModelFlux_inner", "z_free_cModelFluxErr" ],
        'grupo04': [ "objectId", "tract", "g_psfFlux", "g_psfFlux_area", "g_psfFlux_flag", "g_psfFlux_flag_apCorr", "g_psfFlux_flag_edge", "g_psfFlux_flag_noGoodPixels", "g_psfFluxErr", "i_psfFlux", "i_psfFlux_area", "i_psfFlux_flag", "i_psfFlux_flag_apCorr", "i_psfFlux_flag_edge", "i_psfFlux_flag_noGoodPixels", "i_psfFluxErr", "r_psfFlux", "r_psfFlux_area", "r_psfFlux_flag", "r_psfFlux_flag_apCorr", "r_psfFlux_flag_edge", "r_psfFlux_flag_noGoodPixels", "r_psfFluxErr", "u_psfFlux", "u_psfFlux_area", "u_psfFlux_flag", "u_psfFlux_flag_apCorr", "u_psfFlux_flag_edge", "u_psfFlux_flag_noGoodPixels", "u_psfFluxErr", "y_psfFlux", "y_psfFlux_area", "y_psfFlux_flag", "y_psfFlux_flag_apCorr", "y_psfFlux_flag_edge", "y_psfFlux_flag_noGoodPixels", "y_psfFluxErr", "z_psfFlux", "z_psfFlux_area", "z_psfFlux_flag", "z_psfFlux_flag_apCorr", "z_psfFlux_flag_edge", "z_psfFlux_flag_noGoodPixels", "z_psfFluxErr" ],
        'grupo05': [ "objectId", "tract", "g_free_psfFlux", "g_free_psfFlux_flag", "g_free_psfFluxErr", "i_free_psfFlux", "i_free_psfFlux_flag", "i_free_psfFluxErr", "r_free_psfFlux", "r_free_psfFlux_flag", "r_free_psfFluxErr", "u_free_psfFlux", "u_free_psfFlux_flag", "u_free_psfFluxErr", "y_free_psfFlux", "y_free_psfFlux_flag", "y_free_psfFluxErr", "z_free_psfFlux", "z_free_psfFlux_flag", "z_free_psfFluxErr" ],
        'grupo06': [ "objectId", "tract", "g_bdE1", "g_bdE2", "g_bdReB", "g_bdReD", "i_bdE1", "i_bdE2", "i_bdReB", "i_bdReD", "r_bdE1", "r_bdE2", "r_bdReB", "r_bdReD", "u_bdE1", "u_bdE2", "u_bdReB", "u_bdReD", "y_bdE1", "y_bdE2", "y_bdReB", "y_bdReD", "z_bdE1", "z_bdE2", "z_bdReB", "z_bdReD" ],
        #'grupo07': [ "objectId /*% (pow(10,floor(log(objectId::bigint))))::bigint as objectId */", "g_gaap0p5Flux", "g_gaap0p5Flux_flag_bigPsf", "g_gaap0p5FluxErr", "i_gaap0p5Flux", "i_gaap0p5Flux_flag_bigPsf", "i_gaap0p5FluxErr", "r_gaap0p5Flux", "r_gaap0p5Flux_flag_bigPsf", "r_gaap0p5FluxErr", "u_gaap0p5Flux", "u_gaap0p5Flux_flag_bigPsf", "u_gaap0p5FluxErr", "y_gaap0p5Flux", "y_gaap0p5Flux_flag_bigPsf", "y_gaap0p5FluxErr", "z_gaap0p5Flux", "z_gaap0p5Flux_flag_bigPsf", "z_gaap0p5FluxErr" ],
        'grupo07': [ "objectId", "tract"],
        'grupo08': [ "objectId", "tract", "g_gaap0p7Flux", "g_gaap0p7Flux_flag_bigPsf", "g_gaap0p7FluxErr", "i_gaap0p7Flux", "i_gaap0p7Flux_flag_bigPsf", "i_gaap0p7FluxErr", "r_gaap0p7Flux", "r_gaap0p7Flux_flag_bigPsf", "r_gaap0p7FluxErr", "u_gaap0p7Flux", "u_gaap0p7Flux_flag_bigPsf", "u_gaap0p7FluxErr", "y_gaap0p7Flux", "y_gaap0p7Flux_flag_bigPsf", "y_gaap0p7FluxErr", "z_gaap0p7Flux", "z_gaap0p7Flux_flag_bigPsf", "z_gaap0p7FluxErr" ],
        'grupo09': [ "objectId", "tract", "g_gaap1p0Flux", "g_gaap1p0Flux_flag_bigPsf", "g_gaap1p0FluxErr", "i_gaap1p0Flux", "i_gaap1p0Flux_flag_bigPsf", "i_gaap1p0FluxErr", "r_gaap1p0Flux", "r_gaap1p0Flux_flag_bigPsf", "r_gaap1p0FluxErr", "u_gaap1p0Flux", "u_gaap1p0Flux_flag_bigPsf", "u_gaap1p0FluxErr", "y_gaap1p0Flux", "y_gaap1p0Flux_flag_bigPsf", "y_gaap1p0FluxErr", "z_gaap1p0Flux", "z_gaap1p0Flux_flag_bigPsf", "z_gaap1p0FluxErr" ],
        'grupo10': [ "objectId", "tract", "g_gaap1p5Flux", "g_gaap1p5Flux_flag_bigPsf", "g_gaap1p5FluxErr", "i_gaap1p5Flux", "i_gaap1p5Flux_flag_bigPsf", "i_gaap1p5FluxErr", "r_gaap1p5Flux", "r_gaap1p5Flux_flag_bigPsf", "r_gaap1p5FluxErr", "u_gaap1p5Flux", "u_gaap1p5Flux_flag_bigPsf", "u_gaap1p5FluxErr", "y_gaap1p5Flux", "y_gaap1p5Flux_flag_bigPsf", "y_gaap1p5FluxErr", "z_gaap1p5Flux", "z_gaap1p5Flux_flag_bigPsf", "z_gaap1p5FluxErr" ],
        'grupo11': [ "objectId", "tract", "g_gaap2p5Flux", "g_gaap2p5Flux_flag_bigPsf", "g_gaap2p5FluxErr", "i_gaap2p5Flux", "i_gaap2p5Flux_flag_bigPsf", "i_gaap2p5FluxErr", "r_gaap2p5Flux", "r_gaap2p5Flux_flag_bigPsf", "r_gaap2p5FluxErr", "u_gaap2p5Flux", "u_gaap2p5Flux_flag_bigPsf", "u_gaap2p5FluxErr", "y_gaap2p5Flux", "y_gaap2p5Flux_flag_bigPsf", "y_gaap2p5FluxErr", "z_gaap2p5Flux", "z_gaap2p5Flux_flag_bigPsf", "z_gaap2p5FluxErr" ],
        'grupo12': [ "objectId", "tract", "g_gaap3p0Flux", "g_gaap3p0Flux_flag_bigPsf", "g_gaap3p0FluxErr", "i_gaap3p0Flux", "i_gaap3p0Flux_flag_bigPsf", "i_gaap3p0FluxErr", "r_gaap3p0Flux", "r_gaap3p0Flux_flag_bigPsf", "r_gaap3p0FluxErr", "u_gaap3p0Flux", "u_gaap3p0Flux_flag_bigPsf", "u_gaap3p0FluxErr", "y_gaap3p0Flux", "y_gaap3p0Flux_flag_bigPsf", "y_gaap3p0FluxErr", "z_gaap3p0Flux", "z_gaap3p0Flux_flag_bigPsf", "z_gaap3p0FluxErr" ],
        'grupo13': [ "objectId", "tract", "g_gaapFlux_flag", "g_gaapFlux_flag_edge", "g_gaapFlux_flag_gaussianization", "i_gaapFlux_flag", "i_gaapFlux_flag_edge", "i_gaapFlux_flag_gaussianization", "r_gaapFlux_flag", "r_gaapFlux_flag_edge", "r_gaapFlux_flag_gaussianization", "u_gaapFlux_flag", "u_gaapFlux_flag_edge", "u_gaapFlux_flag_gaussianization", "y_gaapFlux_flag", "y_gaapFlux_flag_edge", "y_gaapFlux_flag_gaussianization", "z_gaapFlux_flag", "z_gaapFlux_flag_edge", "z_gaapFlux_flag_gaussianization" ],
        'grupo14': [ "objectId", "tract", "g_gaapOptimalFlux", "g_gaapOptimalFlux_flag_bigPsf", "g_gaapOptimalFluxErr", "i_gaapOptimalFlux", "i_gaapOptimalFlux_flag_bigPsf", "i_gaapOptimalFluxErr", "r_gaapOptimalFlux", "r_gaapOptimalFlux_flag_bigPsf", "r_gaapOptimalFluxErr", "u_gaapOptimalFlux", "u_gaapOptimalFlux_flag_bigPsf", "u_gaapOptimalFluxErr", "y_gaapOptimalFlux", "y_gaapOptimalFlux_flag_bigPsf", "y_gaapOptimalFluxErr", "z_gaapOptimalFlux", "z_gaapOptimalFlux_flag_bigPsf", "z_gaapOptimalFluxErr" ],
        'grupo15': [ "objectId", "tract", "g_gaapPsfFlux", "g_gaapPsfFluxErr", "i_gaapPsfFlux", "i_gaapPsfFluxErr", "r_gaapPsfFlux", "r_gaapPsfFluxErr", "u_gaapPsfFlux", "u_gaapPsfFluxErr", "y_gaapPsfFlux", "y_gaapPsfFluxErr", "z_gaapPsfFlux", "z_gaapPsfFluxErr" ],
}


DP2_OBJECT_GROUP_MAP_FILE = os.path.join(
    _RELEASES_DIR, "lsst", "dp2", "dp2_object_groups.json"
)


def _load_dp2_object_group_map() -> dict:
    """Mapa validado (1248 cols) — fonte: ODS DP2_Object_Groups / Página1."""
    with open(DP2_OBJECT_GROUP_MAP_FILE, encoding="utf-8") as f:
        return json.load(f)


GROUP_COLUMN_MAP["DP2"] = _load_dp2_object_group_map()

# --- DP2: magnitudes derivadas (schema lógico 1248; ausentes no Parquet 1224) ---
# AB mag a partir de fluxo em nJy: mag = -2.5*log10(flux) + 31.4
# magErr = (2.5/ln(10)) * fluxErr/flux  (flux já calibrado em nJy)
AB_MAG_ZP = "31.4"
AB_MAG_ERR_FACTOR = "1.0857362"


def _ab_mag_sql(flux_col: str, mag_col: str) -> str:
    return (
        f"CASE WHEN {flux_col} > 0 THEN -2.5 * log10({flux_col}) + {AB_MAG_ZP} "
        f"ELSE NULL END AS {mag_col}"
    )


def _ab_mag_err_sql(flux_col: str, flux_err_col: str, mag_err_col: str) -> str:
    return (
        f"CASE WHEN {flux_col} > 0 THEN {AB_MAG_ERR_FACTOR} * {flux_err_col} / {flux_col} "
        f"ELSE NULL END AS {mag_err_col}"
    )


def _flux_cols_for_mag_column(mag_col: str):
    """u_psfMag / g_cModelMagErr -> (u_psfFlux, u_psfFluxErr) ou None."""
    if mag_col.endswith("MagErr"):
        stem = mag_col[:-6]
    elif mag_col.endswith("Mag"):
        stem = mag_col[:-3]
    else:
        return None
    if not (stem.endswith("_psf") or stem.endswith("_cModel")):
        return None
    flux = f"{stem}Flux"
    return flux, f"{flux}Err"


def _apply_dp2_derived_magnitudes_in_group_map():
    """Substitui nomes *Mag/*MagErr por expressões SQL (Parquet 1224 cols)."""
    dp2 = GROUP_COLUMN_MAP.get("DP2")
    if not dp2:
        return
    for gname, cols in dp2.items():
        out = []
        for c in cols:
            if c.endswith("MagErr"):
                pair = _flux_cols_for_mag_column(c)
                if pair:
                    flux, flux_err = pair
                    out.append(_ab_mag_err_sql(flux, flux_err, c))
                    continue
            if c.endswith("Mag"):
                pair = _flux_cols_for_mag_column(c)
                if pair:
                    flux, _ = pair
                    out.append(_ab_mag_sql(flux, c))
                    continue
            out.append(c)
        dp2[gname] = out


_apply_dp2_derived_magnitudes_in_group_map()


def column_output_name(entry: str) -> str:
    """Nome de coluna de saída: literal ou alias (... AS col)."""
    entry = entry.strip()
    m = re.search(r'\s+AS\s+("?)([\w]+)\1\s*$', entry, re.IGNORECASE)
    if m:
        return m.group(2)
    return entry.strip('"')


def group_column_names(columns: list) -> list:
    return [column_output_name(c) for c in columns]


def _pg_quote_ident(name: str) -> str:
    """Aspas duplas para identificadores Postgres."""
    return '"' + str(name).replace('"', '""') + '"'


def _pg_qualify(schema: str, table: str) -> str:
    return f"{_pg_quote_ident(schema)}.{_pg_quote_ident(table)}"


def _parse_pg_conn_kv(pg_conn: str) -> dict:
    """Parseia 'host=… dbname=… user=…' (libpq). Senha: .pgpass / PGPASSFILE."""
    parts = pg_conn.split()
    cfg = {}
    for p in parts:
        if '=' in p:
            k, v = p.split('=', 1)
            cfg[k] = v
    return cfg


def _require_pg_extension(pg_conn: str, ext_name: str) -> None:
    """Garante que a extensão já está instalada (pré-requisito do DBA/superuser)."""
    cfg = _parse_pg_conn_kv(pg_conn)
    with psycopg.connect(**cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                "SELECT 1 FROM pg_extension WHERE extname = %s",
                (ext_name,),
            )
            if cur.fetchone() is None:
                print(
                    f"❌ Extensão PostgreSQL '{ext_name}' não está instalada neste banco.\n"
                    f"   O papel de serviço não pode criá-la. Peça ao DBA (superuser) para executar uma vez:\n"
                    f"   CREATE EXTENSION IF NOT EXISTS {ext_name};"
                )
                sys.exit(2)


def physical_group_table_suffix(group_name: str) -> str:
    """Sufixo do nome físico da tabela (mãe/filha): sempre lowercase.

    As chaves de GROUP_COLUMN_MAP podem ter CamelCase descritivo; as colunas
    permanecem como no mapa. Só o identificador da tabela é normalizado.
    """
    return group_name.lower()


def validate_tract_table_map():
    tables = set(TRACT_TABLE_MAP.values())
    if len(tables) > 500:
        print(f"❌ O mapeamento possui {len(tables)} tabelas (> 500). Reduza o número de tabelas.")
        sys.exit(2)

def resolve_table_for_file(filename):
    tract = extract_tract_from_filename(filename)
    if not tract:
        return None
    return TRACT_TABLE_MAP.get(tract)


def _pg_tx(con, sql: str) -> None:
    """BEGIN / COMMIT / ROLLBACK no Postgres via extensão DuckDB."""
    con.execute(f"CALL postgres_execute('postgres_db', '{sql}')")


def _ingest_should_emit(status: str) -> bool:
    level = (INGEST_LOG_LEVEL or 'errors').lower()
    if level == 'all':
        return True
    if level == 'errors':
        return status == 'failed'
    if level == 'success':
        return status == 'ok'
    return status == 'failed'


def _ingest_console_line(rec: dict) -> str:
    status = rec.get('status', '?')
    fname = rec.get('file', '?')
    elapsed = rec.get('elapsed_s')
    elapsed_s = f"{elapsed:.1f}s" if isinstance(elapsed, (int, float)) else "-"
    if status == 'ok':
        dest = rec.get('dest') or rec.get('dest_base') or ''
        return f"OK  {fname}  {elapsed_s}  {dest}".rstrip()
    err = (rec.get('error') or '').replace('\n', ' ').strip()
    group = rec.get('failed_group')
    gbit = f"  group={group}" if group else ""
    return f"FAIL  {fname}  {elapsed_s}{gbit}  {err}"


def _reset_ingest_progress(total: int) -> None:
    with _INGEST_LOG_LOCK:
        _INGEST_PROGRESS.update(total=int(total or 0), done=0, ok=0, fail=0)


def _print_ingest_progress_locked(force_newline: bool = False) -> None:
    """Atualiza uma linha de progresso (caller já segura _INGEST_LOG_LOCK)."""
    t = _INGEST_PROGRESS["total"]
    if t <= 0:
        return
    d = _INGEST_PROGRESS["done"]
    ok = _INGEST_PROGRESS["ok"]
    fail = _INGEST_PROGRESS["fail"]
    pct = 100.0 * d / t
    line = f"… {d}/{t} ({pct:.0f}%)  ok={ok}  fail={fail}"
    # ~20 marcos + final: linha completa no log do `script` sem flood
    step = max(1, t // 20)
    if force_newline or d >= t or (d % step == 0):
        print(f"\r{line}", flush=True)
    else:
        print(f"\r{line}", end="", flush=True)


def _record_ingest_result(rec: dict) -> dict:
    """Console (filtrado) + append JSONL (filtrado) + progresso parcial. Sempre retorna o dict."""
    status = rec.get('status', '')
    emit = _ingest_should_emit(status)
    with _INGEST_LOG_LOCK:
        if _INGEST_PROGRESS["total"] > 0:
            _INGEST_PROGRESS["done"] += 1
            if status == 'ok':
                _INGEST_PROGRESS["ok"] += 1
            elif status == 'failed':
                _INGEST_PROGRESS["fail"] += 1
        if emit:
            # Quebra a linha de progresso antes do detalhe OK/FAIL
            print(flush=True)
            print(_ingest_console_line(rec), flush=True)
            if INGEST_REPORT_DIR:
                os.makedirs(INGEST_REPORT_DIR, exist_ok=True)
                path = os.path.join(INGEST_REPORT_DIR, 'ingest_files.jsonl')
                with open(path, 'a', encoding='utf-8') as fh:
                    fh.write(json.dumps(rec, ensure_ascii=False) + '\n')
        if _INGEST_PROGRESS["total"] > 0:
            _print_ingest_progress_locked(force_newline=emit)
    return rec


def write_ingest_batch_summary(results: list, report_dir: str) -> str:
    """Escreve summary + failed_files.txt. Retorna path do summary."""
    os.makedirs(report_dir, exist_ok=True)
    ok = [r for r in results if r.get('status') == 'ok']
    failed = [r for r in results if r.get('status') == 'failed']

    failed_path = os.path.join(report_dir, 'failed_files.txt')
    with open(failed_path, 'w', encoding='utf-8') as fh:
        for r in failed:
            fh.write(f"{r.get('file', '')}\n")

    summary_path = os.path.join(report_dir, 'ingest_summary.txt')
    lines = [
        f"schema={SCHEMA_NAME}",
        f"total={len(results)} ok={len(ok)} failed={len(failed)}",
        f"log_level={INGEST_LOG_LEVEL}",
        f"failed_files={failed_path}",
        "",
    ]
    if failed:
        lines.append("--- FAILED (reingerir com estes nomes) ---")
        for r in failed:
            lines.append(_ingest_console_line(r))
        lines.append("")
        lines.append(
            "Retry: ./ingest/run.sh -p <perfil> run_ingestion $(cat failed_files.txt)"
        )
    else:
        lines.append("Nenhuma falha.")
    text = "\n".join(lines) + "\n"
    with open(summary_path, 'w', encoding='utf-8') as fh:
        fh.write(text)

    # Sempre ecoa o resumo no console (curto), independente do log_level
    print("", flush=True)
    print("======== INGEST SUMMARY ========", flush=True)
    print(text, end="", flush=True)
    print("================================", flush=True)
    return summary_path


def parse_args():
    parser = argparse.ArgumentParser(
        description="Load Parquet/FITS into Postgres (groups or single), or generate temporary files."
    )
    parser.add_argument(
        "--layout",
        dest="layout",
        choices=["groups", "groups_flat", "single"],
        default="groups",
        help="groups = LSST Object (column groups + LIST(tract); requires --dp; Parquet only). "
             "groups_flat = the same groups, one table per group, no LIST(tract). "
             "single = one table (--table-name); Parquet or FITS (--format).",
    )
    parser.add_argument(
        "--format",
        dest="input_format",
        choices=["parquet", "fits"],
        default="parquet",
        help="File format under --data-dir (layout=single). "
             "groups ignores this and uses parquet. Default: parquet.",
    )
    parser.add_argument(
        "--column-names",
        dest="column_names_mode",
        choices=["camel", "snake"],
        default="camel",
        help="layout=single: camel = names from the file; snake = CamelCase→snake_case "
             "(recommended for FITS visit_summary). Default: camel.",
    )
    parser.add_argument(
        "--fits-hdu",
        dest="fits_hdu",
        type=int,
        default=1,
        help="BINTABLE HDU for format=fits (default: 1). Ignored for parquet.",
    )
    parser.add_argument(
        "--view-name",
        dest="view_name",
        default=None,
        help="View name (groups: default object; single: default = lower(table); "
             "single with table≠Object rejects view_name=object).",
    )
    parser.add_argument("--create-temp-data", action="store_true", help="Create temp_data with 5000 copies of the mock Parquet and exit.")
    parser.add_argument("--create-tables", action="store_true", dest="create_tables", help="Create destination tables from a template file.")
    parser.add_argument("--pg-conn", default="host=/var/run/postgresql dbname=lsst", dest="pg_conn", help="Postgres connection string (e.g. 'host=... user=... dbname=...')")
    parser.add_argument("--schema-name", dest="schema_name", help="Destination schema in Postgres")
    parser.add_argument("--table-name", dest="table_name", help="Single table (required with --layout single)")
    parser.add_argument(
        "--data-dir",
        dest="data_dir",
        help="Directory of .parquet/.parq or .fits/.fit files (see --format)",
    )
    parser.add_argument(
        "--input-files",
        dest="input_files",
        nargs="*",
        default=None,
        help="Subset to load: name, path relative to DATA_DIR, or absolute path inside it. Default: every file of that format.",
    )
    parser.add_argument(
        "--parquet-files",
        dest="parquet_files",
        nargs="*",
        default=None,
        help="Alias of --input-files (compatibility with older profiles).",
    )
    parser.add_argument("--max-workers", dest="max_workers", type=int, help="Number of parallel jobs")
    parser.add_argument(
        "--dp",
        dest="dp",
        required=False,
        default=None,
        choices=["DP0", "DP1_MOCK", "DP2"],
        help="LSST column map (required with --layout groups or groups_flat): DP0, DP1_MOCK, or DP2",
    )
    parser.add_argument(
        "--column-descriptions",
        dest="column_descriptions",
        default=None,
        help="CSV of column descriptions (Column Name, Description). "
             "DP2 groups default: releases/lsst/dp2/schemas/Object.csv",
    )
    parser.add_argument(
        "--id-transform",
        dest="id_transform",
        choices=["none", "negate", "pow_base"],
        default="none",
        help="objectId transform in the SELECT. Default none = value from the Parquet (production). "
             "negate/pow_base are PoC only and require --allow-id-transform.",
    )
    parser.add_argument(
        "--id-base",
        dest="id_base",
        type=int,
        default=1,
        help="Factor N in objectId+(N*10^18) when --id-transform=pow_base (PoC only).",
    )
    parser.add_argument(
        "--allow-id-transform",
        action="store_true",
        dest="allow_id_transform",
        help="Confirm intentional use of --id-transform other than none (required in that case).",
    )
    parser.add_argument("--create-pk-in-parallel", action="store_true", dest="create_pk_in_parallel", help="Create the PK in parallel on every partitioned table")
    parser.add_argument("--drop-pk-in-parallel", action="store_true", dest="drop_pk_in_parallel", help="Drop the PK in parallel on every partitioned table")
    parser.add_argument(
        "--create-consolidated-view",
        action="store_true",
        dest="create_consolidated_view",
        help="Create or replace the consolidated view (LEFT JOIN of the groups on objectId+tract)",
    )
    parser.add_argument(
        "--build-tract-footprints",
        action="store_true",
        dest="build_tract_footprints",
        help="Create or replace SCHEMA.tract_footprints and the tracts_overlapping_cone function",
    )
    parser.add_argument(
        "--footprints-source",
        dest="footprints_source",
        choices=["derived", "skymap_csv"],
        default="derived",
        help="Footprint source: derived (aggregate the coordinate group) | skymap_csv (official CSV)",
    )
    parser.add_argument(
        "--footprints-csv",
        dest="footprints_csv",
        default=None,
        help="CSV tract,ra_c,dec_c,ra_min,ra_max,dec_min,dec_max (with --footprints-source=skymap_csv)",
    )
    parser.add_argument(
        "--create-thin-views",
        action="store_true",
        dest="create_thin_views",
        help="Create views object_sky and object_photometry (join on objectId+tract)",
    )
    parser.add_argument(
        "--view-normalize-names",
        action="store_true",
        dest="view_normalize_names",
        default=True,
        help="In the view, alias CamelCase → snake_case (IDAC default: objectId → object_id)",
    )
    parser.add_argument(
        "--no-view-normalize-names",
        action="store_false",
        dest="view_normalize_names",
        help="Keep CamelCase names in the view (SQL must quote them)",
    )
    parser.add_argument("--create-q3c-indexes", action="store_true", dest="create_q3c_indexes", help="Create Q3C indexes on the coordinate-group tables (grupo00, grupo01, or group00_core_ids_coords_ref)")
    parser.add_argument("--q3c-ra-col", dest="q3c_ra_col", default="coord_ra", help="RA column for the Q3C index (default: coord_ra)")
    parser.add_argument("--q3c-dec-col", dest="q3c_dec_col", default="coord_dec", help="Dec column for the Q3C index (default: coord_dec)")
    parser.add_argument(
        "--create-mag-indexes",
        action="store_true",
        dest="create_mag_indexes",
        help="Shortcut: partial NOT NULL B-tree on band_psfMag and band_cModelMag for tables that have those columns",
    )
    parser.add_argument(
        "--mag-index-bands",
        dest="mag_index_bands",
        default="g,r,i",
        help="Bands for --create-mag-indexes (default: g,r,i)",
    )
    parser.add_argument(
        "--create-btree-indexes",
        action="store_true",
        dest="create_btree_indexes",
        help="Create plain B-tree indexes on the columns listed in --btree-columns (partitions that have them)",
    )
    parser.add_argument(
        "--btree-columns",
        dest="btree_columns",
        default=None,
        help="Comma-separated columns (e.g. g_psfMag,r_psfMag,objectId). Required with --create-btree-indexes",
    )
    parser.add_argument(
        "--btree-partial-not-null",
        action="store_true",
        dest="btree_partial_not_null",
        help="Partial index WHERE \"col\" IS NOT NULL (in addition to the plain B-tree)",
    )
    parser.add_argument("--create-pgsphere-indexes", action="store_true", dest="create_pgsphere_indexes", help="Create GiST indexes (pg_sphere spoint) on the coordinate-group tables (grupo00, grupo01, or group00_core_ids_coords_ref)")
    parser.add_argument("--pgs-ra-col", dest="pgs_ra_col", default="coord_ra", help="RA column for the pg_sphere index (default: coord_ra)")
    parser.add_argument("--pgs-dec-col", dest="pgs_dec_col", default="coord_dec", help="Dec column for the pg_sphere index (default: coord_dec)")
    parser.add_argument(
        "--pk-column",
        dest="pk_column",
        default="objectId,tract",
        help='Composite PK columns, comma-separated (default: "objectId,tract"; PostgreSQL requires the partition key)',
    )
    parser.add_argument("--pg-max-parallel-workers", dest="pg_max_parallel_workers", type=int, default=8, help="Session max_parallel_workers")
    parser.add_argument("--pg-maintenance-work-mem", dest="pg_maintenance_work_mem", default="2GB", help="Session maintenance_work_mem (e.g. 2GB)")
    parser.add_argument(
        "--ingest-log-level",
        dest="ingest_log_level",
        choices=["errors", "success", "all"],
        default="errors",
        help="What to write to the ingest console/JSONL: errors (default), success, or all. "
             "The final summary and failed_files.txt always list failures.",
    )
    parser.add_argument(
        "--ingest-report-dir",
        dest="ingest_report_dir",
        default=None,
        help="Directory for ingest_summary.txt, failed_files.txt, and ingest_files.jsonl. "
             "Default: reports/<schema>/ingest_<timestamp>",
    )

    return parser.parse_args()

def generate_temp_parquet_copies():
    base_file = os.path.join(os.path.dirname(__file__), '..', 'sample', 'dp1_object_scrambled_sample_NOT_REAL_DATA.parquet')
    out_dir = os.path.join(os.path.dirname(__file__), '..', 'temp_data')

    base_file = os.path.normpath(base_file)
    out_dir = os.path.normpath(out_dir)

    if not os.path.exists(base_file):
        print(f"❌ Arquivo base não encontrado: {base_file}")
        sys.exit(1)

    os.makedirs(out_dir, exist_ok=True)

    src_name = os.path.basename(base_file)
    for i in range(1, 5001):
        suffix = f"{i:04d}"
        dst_name = src_name.replace("NOT_REAL_DATA", f"NOT_REAL_DATA_tract_{suffix}")
        dst_path = os.path.join(out_dir, dst_name)
        shutil.copyfile(base_file, dst_path)
        if i % 500 == 0 or i == 1 or i == 5000:
            print(f"📦 Gerado: {dst_path}")
    print(f"✅ Concluído: 5000 arquivos criados em {out_dir}")


def get_table_name(filename):
    base_name = filename.replace(".parq", "")
    truncated_name = base_name[:63]
    #return f'postgres_db.import_parquet_dest_duckto_330.\"{truncated_name}\"'
    #return f'postgres_db.import_parquet_dest_duckto_330.\"objects_all"'
    #return f'postgres_db.teste_normalizacao_vazio.\"objects_all"'
    return f'postgres_db.{SCHEMA_NAME}.\"{TABLE_NAME}"'

def load_column_descriptions(csv_path: str) -> dict:
    """Carrega {Column Name: Description} a partir de um CSV no formato Object_dp2.csv."""
    descriptions = {}
    if not csv_path or not os.path.isfile(csv_path):
        return descriptions
    with open(csv_path, newline='', encoding='utf-8-sig') as f:
        reader = csv.DictReader(f)
        if not reader.fieldnames:
            return descriptions
        # Aceita nomes com variação de caixa/espaços
        field_map = { (h or '').strip().lower(): h for h in reader.fieldnames }
        name_key = field_map.get('column name') or field_map.get('column_name') or field_map.get('name')
        desc_key = field_map.get('description')
        if not name_key or not desc_key:
            print(f"⚠️  CSV de descrições sem colunas 'Column Name'/'Description': {csv_path}")
            return descriptions
        for row in reader:
            col = (row.get(name_key) or '').strip()
            desc = (row.get(desc_key) or '').strip()
            if col and desc:
                descriptions[col] = desc
    return descriptions


def resolve_column_descriptions_path(dp: str, explicit_path: str = None) -> str:
    if explicit_path:
        return explicit_path
    return DP_COLUMN_DESCRIPTION_FILES.get(dp)


def apply_column_comments(
    schema_name: str,
    table_name: str,
    columns: list,
    descriptions: dict,
    pg_conn: str,
    name_transform=None,
) -> int:
    """Aplica COMMENT ON COLUMN. ``name_transform`` mapeia o nome do CSV → nome no PG
    (ex.: camel_to_snake na view). Retorna quantos comments foram setados."""
    if not descriptions:
        return 0
    cfg = _parse_pg_conn_kv(pg_conn)
    applied = 0
    with psycopg.connect(**cfg) as conn:
        with conn.cursor() as cur:
            for col in columns:
                col_name = column_output_name(col)
                desc = descriptions.get(col_name)
                if not desc:
                    continue
                target = name_transform(col_name) if name_transform else col_name
                # Identifiers quoted; description via parameter (escaping seguro)
                cur.execute(
                    f'COMMENT ON COLUMN "{schema_name}"."{table_name}"."{target}" IS %s',
                    (desc,),
                )
                applied += 1
        conn.commit()
    return applied


def create_tables_from_template(template_file=None, partition_by_tract=True):
    # Rebuild mapping in case DATA_DIR was set after module import.
    # groups_flat não usa o mapa: uma tabela objects_<grupo>, sem filhas.
    global TRACT_TABLE_MAP
    base_to_tracts = {}
    unique_bases = []
    if partition_by_tract:
        TRACT_TABLE_MAP = build_tract_table_map_from_files(max_per_table=10)
        validate_tract_table_map()
    # Se não fornecido, tenta pegar do DATA_DIR
    if template_file is None and DATA_DIR:
        candidates = [f for f in os.listdir(DATA_DIR) if f.lower().endswith((".parq", ".parquet"))]
        if candidates:
            template_file = os.path.join(DATA_DIR, candidates[0])

    if not template_file or not os.path.isfile(template_file):
        print("❌ Template file não encontrado. Use --template-file ou garanta arquivos em --data-dir.")
        sys.exit(2)

    if partition_by_tract:
        for tract_str, base in TRACT_TABLE_MAP.items():
            base_to_tracts.setdefault(base, []).append(int(tract_str))
        unique_bases = sorted(base_to_tracts.keys())

    start_time = time.time()
    kind = "mãe + filhas LIST(tract)" if partition_by_tract else "uma tabela por grupo, sem LIST(tract)"
    print(f"🧱 [{start_time}] Criando tabelas por grupo ({kind}) no schema {SCHEMA_NAME} a partir de: {template_file}")
    if COLUMN_DESCRIPTIONS:
        print(f"📝 Descrições de colunas carregadas: {len(COLUMN_DESCRIPTIONS)} (COMMENT ON COLUMN nas tabelas mãe)")
    try:
        with duckdb.connect() as con:
            con.execute("install postgres;")
            con.execute("load postgres;")
            con.execute(f"attach '{PG_CONN}' as postgres_db (type postgres, schema '{SCHEMA_NAME}');")
            con.execute(f"create schema if not exists postgres_db.{SCHEMA_NAME}")

            # Para cada grupo:
            # - cria a mãe objects_grupoYY como PARTITION BY LIST(tract) (se não existir)
            # - cria as filhas objects_XXX_grupoYY como PARTITION OF ... FOR VALUES IN (...)
            total_comments = 0
            for group_name, columns in GROUP_COLUMN_MAP.items():
                cols_list = ','.join(columns)  # assume que 'tract' já está presente
                group_suffix = physical_group_table_suffix(group_name)

                # Deriva estrutura (tipos) a partir do template usando tabela temporária no Postgres
                tmp_parent = f'postgres_db.{SCHEMA_NAME}."__tmp_parent_{group_suffix}__"'
                con.execute(f"drop table if exists {tmp_parent}")
                con.execute(
                    f"create table {tmp_parent} as "
                    f"select {cols_list} from read_parquet('{template_file}', compression='none') limit 0;"
                )

                # Lê definição de colunas via information_schema
                cols_def = con.execute(
                    f"select column_name, data_type from information_schema.columns "
                    f"where table_schema = '{SCHEMA_NAME}' and table_name = '__tmp_parent_{group_suffix}__' "
                    f"order by ordinal_position"
                ).fetchall()
                # Normaliza tipos para Postgres
                type_map = {
                    "DOUBLE": "double precision",
                    "DOUBLE PRECISION": "double precision",
                    "BOOLEAN": "boolean",
                    "BIGINT": "bigint",
                    "INTEGER": "integer",
                    "INT": "integer",
                    "SMALLINT": "smallint",
                    "REAL": "double precision",
                    "FLOAT": "double precision",
                }
                normalized = []
                for name, dtype in cols_def:
                    dt_up = (dtype or "").upper()
                    if dt_up.startswith("CHARACTER VARYING") or dt_up.startswith("VARCHAR"):
                        norm = dtype
                    elif dt_up.startswith("NUMERIC") or dt_up.startswith("DECIMAL"):
                        norm = dtype
                    else:
                        norm = type_map.get(dt_up, dtype)
                    # PoC / join pruning: tract (chave de partição) deve ser NOT NULL
                    if name == "tract":
                        if "NOT NULL" not in (norm or "").upper():
                            norm = f"{norm} NOT NULL"
                    normalized.append(f'"{name}" {norm}')
                cols_sql = ", ".join(normalized)


                parent_schema = SCHEMA_NAME
                parent_name = f"objects_{group_suffix}"
                parent_qualified = _pg_qualify(parent_schema, parent_name)

                # groups: mãe PARTITION BY LIST(tract). groups_flat: tabela simples.
                if partition_by_tract:
                    create_parent_sql = (
                        f"create table if not exists {parent_qualified} ({cols_sql}) "
                        f"partition by list (\"tract\")"
                    )
                else:
                    create_parent_sql = (
                        f"create table if not exists {parent_qualified} ({cols_sql})"
                    )
                con.execute(f"call postgres_execute('postgres_db', '{create_parent_sql}');")

                # Descrições nas colunas da tabela mãe (não altera particionamento)
                if COLUMN_DESCRIPTIONS:
                    total_comments += apply_column_comments(
                        schema_name=parent_schema,
                        table_name=parent_name,
                        columns=columns,
                        descriptions=COLUMN_DESCRIPTIONS,
                        pg_conn=PG_CONN,
                    )

                # Remove a tabela temporária usada para inspecionar tipos
                con.execute(f"drop table if exists {tmp_parent}")

                if not partition_by_tract:
                    continue

                # Cria as partições-filhas para cada base, com os tracts mapeados
                for base in unique_bases:
                    tracts = sorted(base_to_tracts.get(base, []))
                    if not tracts:
                        continue
                    child_name = f"{base}_{group_suffix}"
                    child_qualified = _pg_qualify(SCHEMA_NAME, child_name)
                    tract_list = ",".join(str(t) for t in tracts)

                    create_child_sql = (
                        f"create table {child_qualified} "
                        f"partition of {parent_qualified} "
                        f"for values in ({tract_list})"
                    )

                    create_constraint_child_sql = (
                        f"alter table {child_qualified} "
                        f"add primary key (\"objectId\", \"tract\")"
                    )

                    con.execute(f"call postgres_execute('postgres_db', '{create_child_sql}');")

                    # se quiser criar chave primaria desde o comeco, basta descomentar abaixo
                    #con.execute(f"call postgres_execute('postgres_db', '{create_constraint_child_sql}');")

        end_time = time.time()
        elapsed_time = end_time - start_time
        print(f"✅ Criação de tabelas ({kind}) concluída em {elapsed_time:.2f}s")
        if COLUMN_DESCRIPTIONS:
            print(f"✅ Comments de coluna aplicados: {total_comments}")
    except Exception as e:
        print(f"❌ Erro ao criar tabelas particionadas: {e}")
        sys.exit(1)


def camel_to_snake(name: str) -> str:
    """DetectPrimary → detect_primary; objectId → object_id."""
    s1 = re.sub(r"(.)([A-Z][a-z]+)", r"\1_\2", name)
    return re.sub(r"([a-z0-9])([A-Z])", r"\1_\2", s1).lower()


def build_consolidated_view_sql(
    schema_name: str,
    view_name: str,
    normalize_names: bool = True,
) -> str:
    """Monta CREATE OR REPLACE VIEW com LEFT JOIN dos grupos.

    - Base = primeiro grupo do mapa (grupo00 / group00_...).
    - Satélites = demais grupos.
    - Junção: ``LEFT JOIN … USING ("objectId", "tract")`` (alinha à PK das
      partições e às thin views; evita Nested Loop + Join Filter full-scan).
    - SELECT explícito: satélites omitem ``objectId`` e ``tract`` (já na base),
      evitando coluna duplicada que ``SELECT *`` causaria.
    - Com ``normalize_names=True`` (padrão IDAC / DP1+): aliases snake_case
      na view (``objectId`` → ``object_id``); tabelas físicas mantêm CamelCase.
    """
    if not GROUP_COLUMN_MAP:
        raise ValueError("GROUP_COLUMN_MAP vazio; informe --dp")

    groups = list(GROUP_COLUMN_MAP.items())
    for group_key, cols in groups:
        col_names = group_column_names(cols)
        missing = [c for c in ("objectId", "tract") if c not in col_names]
        if missing:
            raise ValueError(
                f"Grupo '{group_key}' sem colunas obrigatórias para join: {missing}"
            )

    view_q = _pg_qualify(schema_name, view_name)
    using_sql = ", ".join(_pg_quote_ident(c) for c in ("objectId", "tract"))
    # Colunas que não se repetem no SELECT das satélites (já vêm da base / do USING)
    skip_from_satellites = {"objectId", "tract"}

    select_bits = []
    seen = set()
    join_parts = []

    for i, (group_key, cols) in enumerate(groups):
        alias = f"g{i}"
        table = f"objects_{physical_group_table_suffix(group_key)}"
        table_q = _pg_qualify(schema_name, table)

        if i == 0:
            join_parts.append(f"FROM {table_q} AS {alias}")
            cols_to_emit = cols
        else:
            join_parts.append(
                f"LEFT JOIN {table_q} AS {alias} USING ({using_sql})"
            )
            cols_to_emit = [
                c for c in cols if column_output_name(c) not in skip_from_satellites
            ]

        for col in cols_to_emit:
            col_name = column_output_name(col)
            if col_name in seen:
                continue
            seen.add(col_name)
            out_name = camel_to_snake(col_name) if normalize_names else col_name
            select_bits.append(
                f"{alias}.{_pg_quote_ident(col_name)} AS {_pg_quote_ident(out_name)}"
            )

    select_sql = "SELECT\n  " + ",\n  ".join(select_bits)
    return (
        f"CREATE OR REPLACE VIEW {view_q} AS\n"
        f"{select_sql}\n"
        + "\n".join(join_parts)
        + ";"
    )


def create_consolidated_view(
    schema_name: str,
    view_name: str,
    pg_conn: str,
    normalize_names: bool = True,
):
    """Cria a view consolidada no Postgres (tabelas mãe dos grupos + LEFT JOIN).

    Exige PK composta ``("objectId", "tract")`` nas partições e ``tract NOT NULL``
    para o planner usar Index Scan / partition-aware joins.
    Junção: ``LEFT JOIN … USING ("objectId", "tract")``.
    Padrão IDAC: nomes snake_case na view (sem aspas nas consultas).
    """
    sql = build_consolidated_view_sql(schema_name, view_name, normalize_names=normalize_names)
    mode = "snake_case" if normalize_names else "CamelCase"
    print(
        f"🧱 Criando view consolidada {schema_name}.{view_name} "
        f"({len(GROUP_COLUMN_MAP)} grupos, aliases {mode})…"
    )
    print("--- SQL ---")
    print(sql)
    print("-----------")
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        with psycopg.connect(**cfg) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql)
        print(f"✅ View {schema_name}.{view_name} criada/atualizada.")
    except Exception as e:
        print(f"❌ Erro ao criar view consolidada: {e}")
        sys.exit(1)


def _fetch_pg_table_columns(pg_conn: str, schema_name: str, table_name: str) -> list:
    """Colunas físicas de uma tabela (ordem de criação)."""
    cfg = _parse_pg_conn_kv(pg_conn)
    with psycopg.connect(**cfg) as conn:
        with conn.cursor() as cur:
            cur.execute(
                """
                SELECT a.attname
                FROM pg_catalog.pg_attribute AS a
                JOIN pg_catalog.pg_class AS c ON c.oid = a.attrelid
                JOIN pg_catalog.pg_namespace AS n ON n.oid = c.relnamespace
                WHERE n.nspname = %s
                  AND c.relname = %s
                  AND a.attnum > 0
                  AND NOT a.attisdropped
                ORDER BY a.attnum
                """,
                (schema_name, table_name),
            )
            rows = cur.fetchall()
    if not rows:
        raise ValueError(
            f"Tabela {schema_name}.{table_name} não encontrada ou sem colunas"
        )
    return [r[0] for r in rows]


def _resolve_btree_columns(requested: list, physical_columns: list):
    """Mapeia nomes da view (snake_case) para colunas físicas (CamelCase) em layout single."""
    phys_set = set(physical_columns)
    by_snake = {}
    for phys in physical_columns:
        by_snake[camel_to_snake(phys).lower()] = phys
    resolved = []
    mapping_log = []
    unresolved = []
    for req in requested:
        if req in phys_set:
            resolved.append(req)
            continue
        phys = by_snake.get(req.lower())
        if phys:
            resolved.append(phys)
            if phys != req:
                mapping_log.append(f"{req} → {phys}")
            continue
        unresolved.append(req)
        resolved.append(req)
    seen = set()
    cols_unique = []
    for c in resolved:
        if c not in seen:
            seen.add(c)
            cols_unique.append(c)
    return cols_unique, mapping_log, unresolved


def build_single_table_view_sql(
    schema_name: str,
    table_name: str,
    view_name: str,
    column_names: list,
    normalize_names: bool = True,
) -> str:
    """CREATE VIEW sobre uma tabela única (layout single), aliases snake_case opcionais."""
    table_q = _pg_qualify(schema_name, table_name)
    view_q = _pg_qualify(schema_name, view_name)
    select_bits = []
    seen_out = set()
    for col_name in column_names:
        out_name = camel_to_snake(col_name) if normalize_names else col_name
        if out_name in seen_out:
            continue
        seen_out.add(out_name)
        select_bits.append(
            f"t.{_pg_quote_ident(col_name)} AS {_pg_quote_ident(out_name)}"
        )
    if not select_bits:
        raise ValueError(f"Nenhuma coluna para view em {schema_name}.{table_name}")
    select_sql = "SELECT\n  " + ",\n  ".join(select_bits)
    return f"CREATE OR REPLACE VIEW {view_q} AS\n{select_sql}\nFROM {table_q} AS t;"


def create_single_table_view(
    schema_name: str,
    table_name: str,
    view_name: str,
    pg_conn: str,
    normalize_names: bool = True,
):
    """View de consulta sobre tabela única: CamelCase físico → snake_case na view."""
    column_names = _fetch_pg_table_columns(pg_conn, schema_name, table_name)
    sql = build_single_table_view_sql(
        schema_name,
        table_name,
        view_name,
        column_names,
        normalize_names=normalize_names,
    )
    mode = "snake_case" if normalize_names else "CamelCase"
    print(
        f"🧱 Criando view {schema_name}.{view_name} "
        f"sobre {schema_name}.{table_name} ({len(column_names)} colunas, {mode})…"
    )
    print("--- SQL ---")
    print(sql)
    print("-----------")
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        with psycopg.connect(**cfg) as conn:
            conn.autocommit = True
            with conn.cursor() as cur:
                cur.execute(sql)
        print(f"✅ View {schema_name}.{view_name} criada/atualizada.")
        if COLUMN_DESCRIPTIONS:
            transform = camel_to_snake if normalize_names else None
            n = apply_column_comments(
                schema_name=schema_name,
                table_name=view_name,
                columns=column_names,
                descriptions=COLUMN_DESCRIPTIONS,
                pg_conn=pg_conn,
                name_transform=transform,
            )
            print(f"✅ Comments de coluna na view: {n}/{len(column_names)}")
    except Exception as e:
        print(f"❌ Erro ao criar view (layout single): {e}")
        sys.exit(1)


def _first_group_key() -> str:
    if not GROUP_COLUMN_MAP:
        raise ValueError("GROUP_COLUMN_MAP vazio; informe --dp")
    return next(iter(GROUP_COLUMN_MAP.keys()))


def _group_key_matching(*needles: str) -> str:
    """Primeiro grupo cujo nome contém algum needle (case-insensitive)."""
    keys = list(GROUP_COLUMN_MAP.keys())
    lower_map = {k.lower(): k for k in keys}
    for needle in needles:
        n = needle.lower()
        for lk, orig in lower_map.items():
            if n in lk:
                return orig
    raise ValueError(f"Nenhum grupo correspondente a {needles}; mapa={keys}")


def _parent_table_for_group(group_key: str) -> str:
    return f"objects_{physical_group_table_suffix(group_key)}"


def build_tract_footprints_ddl(schema_name: str) -> str:
    table_q = _pg_qualify(schema_name, "tract_footprints")
    return f"""
CREATE TABLE IF NOT EXISTS {table_q} (
  tract text PRIMARY KEY,
  ra_c double precision NOT NULL,
  dec_c double precision NOT NULL,
  ra_min double precision,
  ra_max double precision,
  dec_min double precision,
  dec_max double precision,
  n_objects bigint,
  source text NOT NULL DEFAULT 'derived',
  updated_at timestamptz NOT NULL DEFAULT now()
);
"""


def build_tracts_overlapping_cone_sql(schema_name: str) -> str:
    """Função STABLE: tracts cujo centro (q3c) ou bbox expandido intersecta o cone."""
    fn_q = f"{_pg_quote_ident(schema_name)}.tracts_overlapping_cone"
    fp_q = _pg_qualify(schema_name, "tract_footprints")
    return f"""
CREATE OR REPLACE FUNCTION {fn_q}(
  ra double precision,
  dec double precision,
  radius_deg double precision,
  margin_deg double precision DEFAULT 0.5
)
RETURNS SETOF text
LANGUAGE sql
STABLE
AS $fn$
  SELECT f.tract
  FROM {fp_q} AS f
  WHERE q3c_radial_query(f.ra_c, f.dec_c, ra, dec, radius_deg + margin_deg)
     OR (
          f.ra_min IS NOT NULL AND f.ra_max IS NOT NULL
      AND f.dec_min IS NOT NULL AND f.dec_max IS NOT NULL
      AND f.dec_max >= (dec - (radius_deg + margin_deg))
      AND f.dec_min <= (dec + (radius_deg + margin_deg))
      AND f.ra_max >= (ra - (radius_deg + margin_deg) / GREATEST(cos(radians(dec)), 0.2))
      AND f.ra_min <= (ra + (radius_deg + margin_deg) / GREATEST(cos(radians(dec)), 0.2))
     );
$fn$;
"""


def build_tracts_overlapping_poly_sql(schema_name: str) -> str:
    """Tracts cujo centro está no polígono (q3c) ou bbox intersecta o envelope do poly.

    Vértices: arrays ra[] / dec[] do mesmo comprimento (poligono fechado ou aberto;
    q3c_poly_query aceita o anel). margin_deg expande o bbox dos vértices.
    """
    fn_q = f"{_pg_quote_ident(schema_name)}.tracts_overlapping_poly"
    fp_q = _pg_qualify(schema_name, "tract_footprints")
    return f"""
CREATE OR REPLACE FUNCTION {fn_q}(
  ra double precision[],
  dec double precision[],
  margin_deg double precision DEFAULT 0.5
)
RETURNS SETOF text
LANGUAGE sql
STABLE
AS $fn$
  WITH verts AS (
    SELECT
      unnest(ra) AS vra,
      unnest(dec) AS vdec
  ),
  env AS (
    SELECT
      MIN(vra) - margin_deg AS ra_lo,
      MAX(vra) + margin_deg AS ra_hi,
      MIN(vdec) - margin_deg AS dec_lo,
      MAX(vdec) + margin_deg AS dec_hi
    FROM verts
  )
  SELECT f.tract
  FROM {fp_q} AS f
  CROSS JOIN env e
  WHERE q3c_poly_query(f.ra_c, f.dec_c, ra, dec)
     OR (
          f.ra_min IS NOT NULL AND f.ra_max IS NOT NULL
      AND f.dec_min IS NOT NULL AND f.dec_max IS NOT NULL
      AND f.dec_max >= e.dec_lo
      AND f.dec_min <= e.dec_hi
      AND f.ra_max >= e.ra_lo
      AND f.ra_min <= e.ra_hi
     );
$fn$;
"""


def build_tract_footprints(
    schema_name: str,
    pg_conn: str,
    source: str = "derived",
    footprints_csv: str = None,
):
    """Cria/atualiza tract_footprints + tracts_overlapping_cone/poly.

    source:
      - derived: agrega min/max/avg no parent group00
      - skymap_csv: carrega CSV (tract,ra_c,dec_c,ra_min,ra_max,dec_min,dec_max)
    """
    source = (source or "derived").strip().lower()
    if source not in ("derived", "skymap_csv"):
        raise ValueError("--footprints-source deve ser derived|skymap_csv")
    if source == "skymap_csv" and not footprints_csv:
        raise ValueError("--footprints-source=skymap_csv exige --footprints-csv")

    cfg = _parse_pg_conn_kv(pg_conn)
    table_q = _pg_qualify(schema_name, "tract_footprints")
    g0_key = _first_group_key()
    g0_parent = _parent_table_for_group(g0_key)
    g0_q = _pg_qualify(schema_name, g0_parent)

    print(f"🗺️  tract_footprints em {schema_name} (source={source}, group00={g0_parent})")
    _require_pg_extension(pg_conn, "q3c")
    with psycopg.connect(**cfg) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            cur.execute(build_tract_footprints_ddl(schema_name))
            cur.execute(f"TRUNCATE {table_q}")

            if source == "derived":
                cur.execute(
                    f"""
                    INSERT INTO {table_q}
                      (tract, ra_c, dec_c, ra_min, ra_max, dec_min, dec_max, n_objects, source)
                    SELECT
                      "tract"::text,
                      AVG("coord_ra"),
                      AVG("coord_dec"),
                      MIN("coord_ra"),
                      MAX("coord_ra"),
                      MIN("coord_dec"),
                      MAX("coord_dec"),
                      COUNT(*)::bigint,
                      'derived'
                    FROM {g0_q}
                    WHERE "tract" IS NOT NULL
                      AND "coord_ra" IS NOT NULL
                      AND "coord_dec" IS NOT NULL
                    GROUP BY "tract"
                    """
                )
            else:
                path = footprints_csv
                if not os.path.isfile(path):
                    raise FileNotFoundError(f"CSV de footprints não encontrado: {path}")
                with open(path, newline="", encoding="utf-8") as fh:
                    reader = csv.DictReader(fh)
                    required = {
                        "tract", "ra_c", "dec_c",
                        "ra_min", "ra_max", "dec_min", "dec_max",
                    }
                    if not reader.fieldnames or not required.issubset(
                        {h.strip() for h in reader.fieldnames}
                    ):
                        raise ValueError(
                            "CSV deve ter colunas: "
                            "tract,ra_c,dec_c,ra_min,ra_max,dec_min,dec_max"
                        )
                    rows = []
                    for row in reader:
                        rows.append(
                            (
                                str(row["tract"]).strip(),
                                float(row["ra_c"]),
                                float(row["dec_c"]),
                                float(row["ra_min"]),
                                float(row["ra_max"]),
                                float(row["dec_min"]),
                                float(row["dec_max"]),
                                None,
                                "skymap_csv",
                            )
                        )
                cur.executemany(
                    f"""
                    INSERT INTO {table_q}
                      (tract, ra_c, dec_c, ra_min, ra_max, dec_min, dec_max, n_objects, source)
                    VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s)
                    """,
                    rows,
                )
                print(f"   CSV: {len(rows)} tracts de {path}")

            cur.execute(
                f"""
                CREATE INDEX IF NOT EXISTS tract_footprints_q3c_idx
                  ON {table_q}
                  USING btree (q3c_ang2ipix(ra_c, dec_c))
                """
            )
            cur.execute(build_tracts_overlapping_cone_sql(schema_name))
            cur.execute(build_tracts_overlapping_poly_sql(schema_name))
            cur.execute(f"SELECT COUNT(*) FROM {table_q}")
            n = cur.fetchone()[0]
    print(
        f"✅ tract_footprints: {n} tracts; "
        f"funções {schema_name}.tracts_overlapping_cone / "
        f"{schema_name}.tracts_overlapping_poly prontas."
    )


def build_group_select_list(
    alias: str,
    columns: list,
    normalize_names: bool,
    skip: set = None,
) -> list:
    skip = skip or set()
    bits = []
    seen = set()
    for col in columns:
        col_name = column_output_name(col)
        if col_name in skip or col_name in seen:
            continue
        seen.add(col_name)
        out_name = camel_to_snake(col_name) if normalize_names else col_name
        bits.append(
            f"{alias}.{_pg_quote_ident(col_name)} AS {_pg_quote_ident(out_name)}"
        )
    return bits


def build_thin_view_sql(
    schema_name: str,
    view_name: str,
    group_keys: list,
    normalize_names: bool = True,
    join_with_tract: bool = True,
) -> str:
    """View fina: LEFT JOIN dos grupos dados; join em objectId[+tract]."""
    if not group_keys:
        raise ValueError("group_keys vazio")
    for gk in group_keys:
        if gk not in GROUP_COLUMN_MAP:
            raise ValueError(f"Grupo desconhecido na thin view: {gk}")

    view_q = _pg_qualify(schema_name, view_name)
    if join_with_tract:
        using_sql = ", ".join(_pg_quote_ident(c) for c in ("objectId", "tract"))
    else:
        using_sql = _pg_quote_ident("objectId")
    skip_sat = {"objectId", "tract"}

    select_bits = []
    join_parts = []
    for i, gk in enumerate(group_keys):
        alias = f"g{i}"
        table_q = _pg_qualify(schema_name, _parent_table_for_group(gk))
        cols = GROUP_COLUMN_MAP[gk]
        if i == 0:
            join_parts.append(f"FROM {table_q} AS {alias}")
            select_bits.extend(
                build_group_select_list(alias, cols, normalize_names)
            )
        else:
            join_parts.append(
                f"LEFT JOIN {table_q} AS {alias} USING ({using_sql})"
            )
            select_bits.extend(
                build_group_select_list(
                    alias, cols, normalize_names, skip=skip_sat
                )
            )

    select_sql = "SELECT\n  " + ",\n  ".join(select_bits)
    return (
        f"CREATE OR REPLACE VIEW {view_q} AS\n"
        f"{select_sql}\n"
        + "\n".join(join_parts)
        + ";"
    )


def create_thin_views(
    schema_name: str,
    pg_conn: str,
    normalize_names: bool = True,
):
    """Cria object_sky (grupo espacial) e object_photometry (sky ⋈ psfMag).

    DP2: sky = ``grupo01``; mags psf = ``grupo12`` (derivadas na ingestão).
    Mapas legados: group00 / group04_psfFlux_forced.
    """
    g0 = _first_group_key()
    g_mag = None
    for k in GROUP_COLUMN_MAP:
        lk = k.lower()
        # Preferir grupo dedicado de *psfMag* (DP2 grupo12)
        if lk == "grupo12" or "psfmag" in lk:
            g_mag = k
            break
    if not g_mag:
        for k in GROUP_COLUMN_MAP:
            lk = k.lower()
            if lk.startswith("group04") or "psfflux_forced" in lk or "psfflux" in lk:
                g_mag = k
                break
    if not g_mag:
        g_mag = _group_key_matching("grupo12", "psfflux_forced", "psfflux")

    views = [
        ("object_sky", [g0]),
        ("object_photometry", [g0, g_mag]),
    ]
    cfg = _parse_pg_conn_kv(pg_conn)
    with psycopg.connect(**cfg) as conn:
        conn.autocommit = True
        with conn.cursor() as cur:
            for vname, keys in views:
                sql = build_thin_view_sql(
                    schema_name,
                    vname,
                    keys,
                    normalize_names=normalize_names,
                    join_with_tract=True,
                )
                print(f"--- thin view {schema_name}.{vname} ({keys}) ---")
                print(sql)
                cur.execute(sql)
                print(f"✅ View {schema_name}.{vname} criada/atualizada.")


def format_pk_columns_sql(pk_column: str) -> str:
    """Converte 'objectId,tract' → '"objectId", "tract"'."""
    cols = [c.strip() for c in str(pk_column).split(",") if c.strip()]
    if not cols:
        raise ValueError("--pk-column vazio")
    return ", ".join(_pg_quote_ident(c) for c in cols)


def create_pk_on_partitions_in_parallel(schema_name: str, pk_column: str, max_workers: int, pg_conn: str, pg_max_parallel_workers: int, pg_maintenance_work_mem: str):
    """Descobre todas as tabelas filhas (partições) no schema e cria PK em paralelo.

    - Considera partições com ``pg_class.relispartition = true``.
    - PK composta padrão PoC: ``("objectId", "tract")`` — em tabelas particionadas
      o Postgres exige que a PK inclua a coluna de particionamento (``tract``).
    - Não cria índice B-tree isolado só em ``tract``; ele entra via a PK composta.
    - Seta parâmetros de sessão: max_parallel_workers e maintenance_work_mem.
    """
    start_time = time.time()
    pk_sql = format_pk_columns_sql(pk_column)
    print(f"🔧 [{start_time}] Iniciando criação de PKs em paralelo no schema {schema_name} (colunas: {pk_column})")
    # Descobrir as partições a partir do catálogo diretamente no Postgres via psycopg
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        with psycopg.connect(**cfg) as conn:
            with conn.cursor() as cur:
                    if GROUPS_FLAT:
                        rel_filter = (
                            "c.relkind = 'r' and not c.relispartition "
                            "and c.relname ~ '^objects_(grupo|group)'"
                        )
                    else:
                        rel_filter = "c.relispartition = true"
                    cur.execute(
                        f"""
                        select n.nspname as schema, c.relname as table
                          from pg_class c
                          join pg_namespace n on n.oid = c.relnamespace
                         where n.nspname = %s and {rel_filter}
                         order by 1,2
                        """,
                        (schema_name,)
                    )
                    partitions = [f'{r[0]}."{r[1]}"' for r in cur.fetchall()]

        if not partitions:
            print("❌ Nenhuma tabela encontrada para criação de PK.")
            sys.exit(2)

        print(f"🔧 Encontradas {len(partitions)} partições para criar PK ({pk_sql}).")

        def worker(table_qualified: str):
            try:
                with psycopg.connect(**cfg) as connw:
                    print(f"[{time.time()}] ✅ Criando PK: {table_qualified}")
                    with connw.cursor() as curw:
                        curw.execute("set max_parallel_workers = %s", (pg_max_parallel_workers,))
                        curw.execute("set maintenance_work_mem = %s", (pg_maintenance_work_mem,))
                        curw.execute(f"alter table {table_qualified} add primary key ({pk_sql});")

                        end_time = time.time()
                        elapsed_time = end_time - start_time
                        print(f"[{end_time}] ✅ PK criada: {table_qualified} em {elapsed_time:.2f} segundos")
                return None
            except Exception as e:
                msg = f"❌ Falha PK em {table_qualified}: {e}"
                print(msg)
                return msg

        max_workers_eff = max(1, max_workers or 1)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_eff) as ex:
            errors = [e for e in ex.map(worker, partitions) if e]

        end_time = time.time()
        if errors:
            print(f"❌ [{end_time}] {len(errors)} erros na criação de PK. Duração: {end_time - start_time:.2f}s")
            sys.exit(1)
        print(f"✅ [{end_time}] PK criada em todas as partições. Duração: {end_time - start_time:.2f}s")
    except Exception as e:
        print(f"❌ Erro ao preparar criação de PK em paralelo: {e}")
        sys.exit(1)





def create_pk_on_partitions_in_parallel_via_duck_db_old(schema_name: str, pk_column: str, max_workers: int, pg_conn: str, pg_max_parallel_workers: int, pg_maintenance_work_mem: str):
    """Descobre todas as tabelas filhas (partições) no schema e cria PK em paralelo.

    - Considera como partições aquelas cujo nome contém um '_' separando base e grupo,
      compatível com o padrão "objects_XXX_grupoYY" criado neste script.
    - Executa ALTER TABLE <schema>.<tabela> ADD PRIMARY KEY ("<pk_column>") em paralelo.
    - Seta parâmetros de sessão: max_parallel_workers e maintenance_work_mem.
    """
    start_time = time.time()
    print(f"🔧 [{start_time}] Iniciando criação de PKs em paralelo no schema {schema_name} (coluna: {pk_column})")

    # Descobrir as partições a partir do catálogo do Postgres via DuckDB postgres extension
    #try:
    with duckdb.connect() as con:
        con.execute("load postgres;")
        con.execute(f"attach '{pg_conn}' as postgres_db (type postgres, schema '{schema_name}');")

        # Buscar tabelas que sejam partições (relispartition = true) no schema alvo
        query = f"""
            select n.nspname as schema, c.relname as table
            from pg_class c
            join pg_namespace n on n.oid = c.relnamespace
            where n.nspname = $${schema_name}$$ and c.relispartition = true
            order by 1,2
        """
        partitions = [f'{row[0]}."{row[1]}"' for row in con.execute(f"select * from postgres_query('postgres_db', '{query}')").fetchall()]

    if not partitions:
        print("ℹ️ Nenhuma partição encontrada para criação de PK.")
        return

    print(f"🔧 Encontradas {len(partitions)} partições para criar PK ({pk_column}).")

    errors = []

    def worker(table_qualified: str):
        try:
            with duckdb.connect() as conw:
                print(f"[{time.time()}] ✅ Criando PK: {table_qualified}")
                conw.execute("load postgres;")
                conw.execute(f"attach '{pg_conn}' as postgres_db (type postgres, schema '{schema_name}');")
                print('aquiiiii 1')
                # Setar GUCs na sessão
                conw.execute(f"call postgres_execute('postgres_db', 'set max_parallel_workers = $${pg_max_parallel_workers}$$');")
                conw.execute(f"call postgres_execute('postgres_db', 'set maintenance_work_mem = $${pg_maintenance_work_mem}$$');")
                print('aquiiiii 2')
                # Executar ALTER TABLE
                alter_sql = f"alter table {table_qualified} add primary key ({format_pk_columns_sql(pk_column)});"
                conw.execute(f"call postgres_execute('postgres_db', '{alter_sql}');")

                print('aquiiiii 3')
                end_time = time.time()
                elapsed_time = end_time - start_time
                print('aquiiiii 4')
                print(f"[{end_time}] ✅ PK criada: {table_qualified} em {elapsed_time:.2f} segundos")
        except Exception as e:
            msg = f"[{end_time}] ❌ Falha PK em {table_qualified} em {elapsed_time:.2f} segundos: {e}"
            print(msg)
            errors.append(msg)

    max_workers_eff = max(1, max_workers or 1)
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_eff) as ex:
        ex.map(worker, partitions)

    end_time = time.time()
    elapsed_time = end_time - start_time
    if errors:
        print(f"[{end_time}] ⚠️ Finalizado com {len(errors)} erros na criação de PK em {elapsed_time:.2f} segundos")
    else:
        print(f"[{end_time}] ✅ PK criada em todas as partições em {elapsed_time:.2f} segundos")
    #except Exception as e:
    #    end_time = time.time()
    #    elapsed_time = end_time - start_time
    #    msg = f"[{end_time}] ❌ Erro ao preparar a criação de PK em paralelo. em {elapsed_time:.2f} segundos: {e}"
    #    print(msg)

def drop_pk_on_partitions_in_parallel(schema_name: str, max_workers: int, pg_conn: str, pg_max_parallel_workers: int, pg_maintenance_work_mem: str):
    """Remove a PK de todas as partições no schema, em paralelo.

    - Identifica partições e suas constraints de PK via catálogo.
    - Executa ALTER TABLE <schema>.<tabela> DROP CONSTRAINT <pk_name> em paralelo.
    """
    start_time = time.time()
    print(f"🧹 [{start_time}] Iniciando remoção de PKs em paralelo no schema {schema_name}")
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        with psycopg.connect(**cfg) as conn:
            with conn.cursor() as cur:
                if GROUPS_FLAT:
                    rel_filter = (
                        "c.relkind = 'r' and not c.relispartition "
                        "and c.relname ~ '^objects_(grupo|group)'"
                    )
                else:
                    rel_filter = "c.relispartition = true"
                cur.execute(
                    f"""
                    select n.nspname as schema,
                           c.relname as table,
                           con.conname as pk_name
                      from pg_class c
                      join pg_namespace n on n.oid = c.relnamespace
                      join pg_index i on i.indrelid = c.oid and i.indisprimary
                      join pg_constraint con on con.conindid = i.indexrelid and con.contype = 'p'
                     where n.nspname = %s and {rel_filter}
                     order by 1,2
                    """,
                    (schema_name,)
                )
                rows = cur.fetchall()
                targets = [(f'{r[0]}."{r[1]}"', r[2]) for r in rows]

        if not targets:
            print("ℹ️ Nenhuma PK encontrada para remoção nas partições.")
            return

        print(f"🧹 Removendo PK em {len(targets)} partições…")

        def worker(entry):
            table_qualified, pk_name = entry
            try:
                with psycopg.connect(**cfg) as connw:
                    with connw.cursor() as curw:
                        curw.execute("set max_parallel_workers = %s", (pg_max_parallel_workers,))
                        curw.execute("set maintenance_work_mem = %s", (pg_maintenance_work_mem,))
                        curw.execute(f"alter table {table_qualified} drop constraint \"{pk_name}\";")
                        print(f"✅ PK removida: {table_qualified} ({pk_name})")
                return None
            except Exception as e:
                msg = f"❌ Falha ao remover PK em {table_qualified}: {e}"
                print(msg)
                return msg

        max_workers_eff = max(1, max_workers or 1)
        with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers_eff) as ex:
            errors = [e for e in ex.map(worker, targets) if e]

        end_time = time.time()
        if errors:
            print(f"❌ [{end_time}] {len(errors)} erros na remoção de PK. Duração: {end_time - start_time:.2f}s")
            sys.exit(1)
        print(f"✅ [{end_time}] Remoção de PK concluída em todas as partições. Duração: {end_time - start_time:.2f}s")
    except Exception as e:
        print(f"❌ Erro ao preparar remoção de PK em paralelo: {e}")
        sys.exit(1)

def create_q3c_indexes_on_group00(
    schema_name: str,
    ra_col: str,
    dec_col: str,
    max_workers: int,
    pg_conn: str,
    table_name=None,
):
    start_time = time.time()
    if table_name:
        print(
            f"🧭 [{start_time}] Índices Q3C em {schema_name}.{table_name} "
            f"({ra_col}, {dec_col})"
        )
    else:
        print(
            f"🧭 [{start_time}] Iniciando criação de índices Q3C em {schema_name} "
            f"(grupo00) usando colunas {ra_col},{dec_col}"
        )
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        if table_name:
            partitions = [_pg_qualify(schema_name, table_name)]
        else:
            with psycopg.connect(**cfg) as conn:
                with conn.cursor() as cur:
                    if GROUPS_FLAT:
                        name_re = "^objects_(grupo00|grupo01|group00_core_ids_coords_ref)$"
                        rel_filter = "c.relkind = 'r' and not c.relispartition"
                    else:
                        name_re = "^objects_[0-9]{3}_(grupo00|grupo01|group00_core_ids_coords_ref)$"
                        rel_filter = "c.relispartition = true"
                    cur.execute(
                        f"""
                        select n.nspname as schema, c.relname as table
                          from pg_class c
                          join pg_namespace n on n.oid = c.relnamespace
                         where n.nspname = %s
                           and {rel_filter}
                           and c.relname ~ %s
                         order by 1,2
                        """,
                        (schema_name, name_re),
                    )
                    partitions = [f'{r[0]}."{r[1]}"' for r in cur.fetchall()]

        if not partitions:
            if table_name:
                print(f"❌ Tabela {schema_name}.{table_name} não encontrada para índice Q3C.")
            else:
                print("❌ Nenhuma tabela do grupo de coordenadas encontrada para índice Q3C.")
            sys.exit(2)

        _require_pg_extension(pg_conn, "q3c")

        def worker(table_qualified: str):
            try:
                with psycopg.connect(**cfg) as connw:
                    with connw.cursor() as curw:
                        idx_name = table_qualified.split('.')[-1].strip('"') + f"_{ra_col}_{dec_col}_q3c_idx"
                        curw.execute(
                            f"create index if not exists \"{idx_name}\" on {table_qualified} using btree (q3c_ang2ipix(\"{ra_col}\", \"{dec_col}\"))"
                        )
                        print(f"✅ Q3C idx criado: {table_qualified} -> {idx_name}")
                return None
            except Exception as e:
                msg = f"❌ Falha Q3C em {table_qualified}: {e}"
                print(msg)
                return msg

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, max_workers or 4)) as ex:
            errors = [e for e in ex.map(worker, partitions) if e]

        end_time = time.time()
        if errors:
            print(f"❌ [{end_time}] {len(errors)} erros na criação de índices Q3C. Duração: {end_time - start_time:.2f}s")
            sys.exit(1)
        if table_name:
            print(f"✅ [{end_time}] Índice Q3C criado em {schema_name}.{table_name}. Duração: {end_time - start_time:.2f}s")
        else:
            print(f"✅ [{end_time}] Índices Q3C criados em todas as partições grupo00. Duração: {end_time - start_time:.2f}s")
    except SystemExit:
        raise
    except Exception as e:
        print(f"❌ Erro ao preparar criação de índices Q3C: {e}")
        sys.exit(1)


def _btree_index_name(table: str, col: str) -> str:
    """Nome de índice <= 63 chars (limite Postgres)."""
    name = f"{table}_{col}_btree_idx"
    if len(name) <= 63:
        return name
    # encurta o prefixo da tabela
    budget = 63 - len(col) - len("_btree_idx") - 1
    prefix = table[-budget:] if budget > 0 else "t"
    return f"{prefix}_{col}_btree_idx"[:63]


def create_btree_indexes_on_columns(
    schema_name: str,
    columns: list,
    max_workers: int,
    pg_conn: str,
    partial_not_null: bool = False,
    table_name=None,
):
    """Cria B-tree (IF NOT EXISTS) nas partições ou numa tabela única (layout single).

    Descobre automaticamente em quais ``objects_*`` partições cada coluna existe,
    ou usa ``table_name`` quando informado.
    """
    start_time = time.time()
    columns = [c.strip() for c in columns if c and str(c).strip()]
    # preserva ordem, remove duplicatas
    seen = set()
    cols_unique = []
    for c in columns:
        if c not in seen:
            seen.add(c)
            cols_unique.append(c)
    columns = cols_unique

    if not columns:
        print("❌ Informe ao menos uma coluna em --btree-columns")
        sys.exit(2)

    requested = list(columns)
    mapping_log = []
    unresolved = []
    if table_name:
        physical = _fetch_pg_table_columns(pg_conn, schema_name, table_name)
        columns, mapping_log, unresolved = _resolve_btree_columns(requested, physical)

    mode = "parcial WHERE IS NOT NULL" if partial_not_null else "B-tree padrão"
    target = f"{schema_name}.{table_name}" if table_name else schema_name
    print(f"🔭 [{start_time}] Índices ({mode}) em {target}: {requested}")
    for line in mapping_log:
        print(f"ℹ️ btree: {line}")

    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        jobs = []  # (table_q, col, idx_name)
        with psycopg.connect(**cfg) as conn:
            with conn.cursor() as cur:
                if table_name:
                    cur.execute(
                        """
                        select n.nspname, c.relname, a.attname
                          from pg_class c
                          join pg_namespace n on n.oid = c.relnamespace
                          join pg_attribute a on a.attrelid = c.oid
                         where n.nspname = %s
                           and c.relname = %s
                           and c.relkind = 'r'
                           and a.attname = any(%s)
                           and a.attnum > 0
                           and not a.attisdropped
                         order by 1, 2, 3
                        """,
                        (schema_name, table_name, columns),
                    )
                else:
                    if GROUPS_FLAT:
                        rel_filter = (
                            "c.relkind = 'r' and not c.relispartition "
                            "and c.relname ~ '^objects_(grupo|group)'"
                        )
                    else:
                        rel_filter = (
                            "c.relispartition = true "
                            "and c.relname like 'objects\\_%%' escape '\\'"
                        )
                    cur.execute(
                        f"""
                        select n.nspname, c.relname, a.attname
                          from pg_class c
                          join pg_namespace n on n.oid = c.relnamespace
                          join pg_attribute a on a.attrelid = c.oid
                         where n.nspname = %s
                           and {rel_filter}
                           and a.attname = any(%s)
                           and a.attnum > 0
                           and not a.attisdropped
                         order by 1, 2, 3
                        """,
                        (schema_name, columns),
                    )
                for schema, table, col in cur.fetchall():
                    table_q = f'{schema}."{table}"'
                    jobs.append((table_q, col, _btree_index_name(table, col)))

        if not jobs:
            if table_name:
                print(
                    f"❌ Nenhuma das colunas em {schema_name}.{table_name}. "
                    "Use nomes físicos (objectId) ou aliases da view (object_id)."
                )
            else:
                print(
                    "❌ Nenhuma partição com essas colunas. "
                    "Confira o schema e se as colunas existem após a ingestão."
                )
            sys.exit(2)

        found_cols = sorted({j[1] for j in jobs})
        missing = [c for c in columns if c not in found_cols]
        if missing:
            print(f"⚠️ Colunas não encontradas (ignoradas): {missing}")
        if table_name and unresolved:
            still_bad = [u for u in unresolved if u in missing]
            if still_bad:
                print(f"⚠️ Sem correspondência física para: {still_bad}")

        print(f"🔧 {len(jobs)} índices a criar (IF NOT EXISTS).")

        def worker(job):
            table_q, col, idx_name = job
            try:
                with psycopg.connect(**cfg) as connw:
                    connw.autocommit = True
                    with connw.cursor() as curw:
                        where = f' WHERE "{col}" IS NOT NULL' if partial_not_null else ""
                        curw.execute(
                            f'CREATE INDEX IF NOT EXISTS "{idx_name}" '
                            f'ON {table_q} USING btree ("{col}"){where}'
                        )
                        print(f"✅ btree: {table_q}.\"{col}\" -> {idx_name}")
                return None
            except Exception as e:
                msg = f"❌ Falha btree {table_q}.{col}: {e}"
                print(msg)
                return msg

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, max_workers or 4)) as ex:
            errors = [e for e in ex.map(worker, jobs) if e]

        end_time = time.time()
        if errors:
            print(
                f"❌ [{end_time}] btree: {len(errors)} erros. "
                f"Duração: {end_time - start_time:.2f}s"
            )
            sys.exit(1)
        print(
            f"✅ [{end_time}] btree OK ({len(jobs)}). "
            f"Duração: {end_time - start_time:.2f}s"
        )
    except SystemExit:
        raise
    except Exception as e:
        print(f"❌ Erro ao preparar índices btree: {e}")
        sys.exit(1)


def create_mag_indexes_on_partitions(
    schema_name: str,
    bands: list,
    max_workers: int,
    pg_conn: str,
    table_name=None,
):
    """Atalho: g/r/i (ou bandas) × psfMag + cModelMag, índice parcial NOT NULL."""
    bands = [b.strip().lower() for b in bands if b and b.strip()]
    if not bands:
        print("❌ Nenhuma banda informada para --mag-index-bands")
        sys.exit(2)
    columns = []
    for band in bands:
        columns.append(f"{band}_psfMag")
        columns.append(f"{band}_cModelMag")
    create_btree_indexes_on_columns(
        schema_name=schema_name,
        columns=columns,
        max_workers=max_workers,
        pg_conn=pg_conn,
        partial_not_null=True,
        table_name=table_name,
    )


def create_pgsphere_indexes_on_group00(
    schema_name: str,
    ra_col: str,
    dec_col: str,
    max_workers: int,
    pg_conn: str,
    pg_max_parallel_workers: int,
    pg_maintenance_work_mem: str,
    table_name=None,
):
    start_time = time.time()
    if table_name:
        print(
            f"🧭 [{start_time}] Índice pg_sphere (GiST) em {schema_name}.{table_name} "
            f"({ra_col}, {dec_col})"
        )
    else:
        print(
            f"🧭 [{start_time}] Iniciando criação de índices pg_sphere (GiST) em {schema_name} "
            f"(grupo00) usando colunas {ra_col},{dec_col}"
        )
    try:
        cfg = _parse_pg_conn_kv(pg_conn)
        if table_name:
            partitions = [_pg_qualify(schema_name, table_name)]
        else:
            with psycopg.connect(**cfg) as conn:
                with conn.cursor() as cur:
                    if GROUPS_FLAT:
                        name_re = "^objects_(grupo00|grupo01|group00_core_ids_coords_ref)$"
                        rel_filter = "c.relkind = 'r' and not c.relispartition"
                    else:
                        name_re = "^objects_[0-9]{3}_(grupo00|grupo01|group00_core_ids_coords_ref)$"
                        rel_filter = "c.relispartition = true"
                    cur.execute(
                        f"""
                        select n.nspname as schema, c.relname as table
                          from pg_class c
                          join pg_namespace n on n.oid = c.relnamespace
                         where n.nspname = %s
                           and {rel_filter}
                           and c.relname ~ %s
                         order by 1,2
                        """,
                        (schema_name, name_re),
                    )
                    partitions = [f'{r[0]}."{r[1]}"' for r in cur.fetchall()]

        if not partitions:
            if table_name:
                print(f"❌ Tabela {schema_name}.{table_name} não encontrada para índice pg_sphere.")
            else:
                print("❌ Nenhuma tabela do grupo de coordenadas encontrada para índice pg_sphere.")
            sys.exit(2)

        _require_pg_extension(pg_conn, "pg_sphere")

        def worker(table_qualified: str):
            try:
                with psycopg.connect(**cfg) as connw:
                    with connw.cursor() as curw:
                        idx_name = table_qualified.split('.')[-1].strip('"') + f"_{ra_col}_{dec_col}_spoint_gist_idx"
                        curw.execute("set max_parallel_workers = %s", (pg_max_parallel_workers,))
                        curw.execute("set maintenance_work_mem = %s", (pg_maintenance_work_mem,))
                        curw.execute(
                            f"create index if not exists \"{idx_name}\" on {table_qualified} using gist (spoint(radians(\"{ra_col}\"), radians(\"{dec_col}\")))"
                        )
                        print(f"✅ pg_sphere GiST idx criado: {table_qualified} -> {idx_name}")
                return None
            except Exception as e:
                msg = f"❌ Falha pg_sphere em {table_qualified}: {e}"
                print(msg)
                return msg

        with concurrent.futures.ThreadPoolExecutor(max_workers=max(1, max_workers or 4)) as ex:
            errors = [e for e in ex.map(worker, partitions) if e]

        end_time = time.time()
        if errors:
            print(f"❌ [{end_time}] {len(errors)} erros na criação de índices pg_sphere. Duração: {end_time - start_time:.2f}s")
            sys.exit(1)
        if table_name:
            print(f"✅ [{end_time}] Índice pg_sphere criado em {schema_name}.{table_name}. Duração: {end_time - start_time:.2f}s")
        else:
            print(f"✅ [{end_time}] Índices pg_sphere criados em todas as partições grupo00. Duração: {end_time - start_time:.2f}s")
    except SystemExit:
        raise
    except Exception as e:
        print(f"❌ Erro ao preparar criação de índices pg_sphere: {e}")
        sys.exit(1)


def insert_with_columns_from_parquet_to_postgres(parquet_file):
    """Legado / não particionado por tract; TX por arquivo no Postgres."""
    file_path = os.path.join(DATA_DIR, parquet_file)
    start_time = time.time()
    rec = {
        "file": parquet_file,
        "status": "failed",
        "elapsed_s": None,
        "error": None,
        "failed_group": None,
        "dest": None,
    }
    try:
        with duckdb.connect() as con:
            con.execute("install postgres;")
            con.execute("load postgres;")
            con.execute(f"attach '{PG_CONN}' as postgres_db (type postgres, schema '{SCHEMA_NAME}');")
            _pg_tx(con, "BEGIN")
            try:
                for group_name, columns in GROUP_COLUMN_MAP.items():
                    columns_str = _project_group_columns(columns)
                    dest = _pg_quote_ident(f"objects_{physical_group_table_suffix(group_name)}")
                    schema_q = _pg_quote_ident(SCHEMA_NAME)
                    copy_sql = f"""
                    insert into postgres_db.{schema_q}.{dest}
                    select {columns_str}
                    from read_parquet('{file_path}', compression = 'none');
                    """
                    rec["failed_group"] = group_name
                    if (INGEST_LOG_LEVEL or "").lower() == "all":
                        print(f"  … {parquet_file} -> {group_name}", flush=True)
                    con.execute(copy_sql)
                _pg_tx(con, "COMMIT")
            except Exception:
                try:
                    _pg_tx(con, "ROLLBACK")
                except Exception:
                    pass
                raise
        rec["status"] = "ok"
        rec["failed_group"] = None
        rec["error"] = None
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)
    except Exception as e:
        rec["status"] = "failed"
        rec["error"] = str(e)
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)


def _duck_expr_without_alias(entry: str) -> str:
    """Expressão DuckDB sem o ``AS alias`` final (se houver)."""
    entry = entry.strip()
    m = re.search(r"^(.*)\s+AS\s+(\"?[\w]+\"?)\s*$", entry, re.IGNORECASE)
    if m:
        return m.group(1).strip()
    return entry.strip('"')


def _duck_finite_or_null(expr: str, out_name: str) -> str:
    """FLOAT/DOUBLE não finito (NaN, ±Inf) → NULL; demais tipos intactos.

    Paridade com o TAP DP2: no Parquet Inf marca valor não calculável; no TAP é NULL.
    """
    e = f"({expr})"
    out = _pg_quote_ident(out_name)
    return (
        f"CASE "
        f"WHEN typeof({e}) IN ('FLOAT', 'DOUBLE') "
        f"AND (isnan(CAST({e} AS DOUBLE)) OR isinf(CAST({e} AS DOUBLE))) "
        f"THEN NULL "
        f"ELSE {e} "
        f"END AS {out}"
    )


def _project_group_columns(columns):
    """Lista SELECT por grupo: transform de objectId + float não finito → NULL."""
    transformed = []
    for c in columns:
        cname = c.strip()
        out_name = column_output_name(cname)
        if out_name == "objectId":
            if ID_TRANSFORM == "negate":
                expr = "(-objectId)"
            elif ID_TRANSFORM == "pow_base":
                expr = f"(objectId + (pow(10, 18) * {ID_BASE})::bigint)"
            else:
                expr = "objectId"
            # bigint: sem wrap Inf (typeof ≠ FLOAT/DOUBLE)
            transformed.append(f"{expr} AS {_pg_quote_ident('objectId')}")
        else:
            expr = _duck_expr_without_alias(cname)
            transformed.append(_duck_finite_or_null(expr, out_name))
    return ",".join(transformed)


def insert_groups_partitioned_by_tract(parquet_file):
    """Ingere um Parquet em todos os grupos; TX atômica no Postgres.

    layout=groups: destino é a filha objects_NNN_<grupo> do tract do arquivo.
    layout=groups_flat: destino é a tabela objects_<grupo> (vários arquivos em paralelo).
    """
    file_path = os.path.join(DATA_DIR, parquet_file)
    start_time = time.time()
    tract = extract_tract_from_filename(parquet_file)
    rec = {
        "file": parquet_file,
        "status": "failed",
        "tract": tract,
        "dest_base": None,
        "elapsed_s": None,
        "error": None,
        "failed_group": None,
    }
    try:
        if GROUPS_FLAT:
            dest_base = "objects"
        else:
            dest_base = resolve_table_for_file(parquet_file)
            if not dest_base:
                rec["error"] = (
                    f"Tract não extraído ou sem partição mapeada (tract={tract}). "
                    "Confira o nome do arquivo e se run_create_tables usou o mesmo DATA_DIR."
                )
                rec["elapsed_s"] = time.time() - start_time
                return _record_ingest_result(rec)

        rec["dest_base"] = dest_base
        with duckdb.connect() as con:
            con.execute("install postgres;")
            con.execute("load postgres;")
            con.execute(f"attach '{PG_CONN}' as postgres_db (type postgres, schema '{SCHEMA_NAME}');")
            _pg_tx(con, "BEGIN")
            try:
                for group_name, columns in GROUP_COLUMN_MAP.items():
                    columns_str = _project_group_columns(columns)
                    dest_table = f'{dest_base}_{physical_group_table_suffix(group_name)}'
                    qualified = (
                        f'postgres_db.{_pg_quote_ident(SCHEMA_NAME)}.'
                        f'{_pg_quote_ident(dest_table)}'
                    )
                    sql = f"""
                    insert into {qualified}
                    select {columns_str}
                    from read_parquet('{file_path}', compression='none');
                    """
                    rec["failed_group"] = group_name
                    if (INGEST_LOG_LEVEL or "").lower() == "all":
                        print(f"  … {parquet_file} -> {dest_table}", flush=True)
                    con.execute(sql)
                _pg_tx(con, "COMMIT")
            except Exception:
                try:
                    _pg_tx(con, "ROLLBACK")
                except Exception:
                    pass
                raise

        rec["status"] = "ok"
        rec["failed_group"] = None
        rec["error"] = None
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)
    except Exception as e:
        rec["status"] = "failed"
        rec["error"] = str(e)
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)


def create_single_table_from_template(template_file=None):
    """DDL de uma tabela: CREATE TABLE AS SELECT * FROM fonte LIMIT 0.

    Layout opcional (perfil layout=single): cargas sem partição por tract/grupo
    e catálogos legados (DES Y6 Gold, 2MASS, etc.). Aceita --format parquet|fits.

    FITS: schema = union de 1 arquivo por subdir de filtro (u/g/r/…), para não
    perder colunas presentes só em algumas bandas (ex. wcsSkypixId).
    """
    is_fits = (INPUT_FORMAT or "parquet").lower() == "fits"
    probe_paths = []
    if template_file is None and DATA_DIR:
        if is_fits:
            probe_paths = _fits_schema_probe_paths(DATA_DIR)
            if probe_paths:
                template_file = probe_paths[0]
        else:
            candidates = list_input_files(DATA_DIR)
            if candidates:
                template_file = os.path.join(DATA_DIR, sorted(candidates)[0])

    if (not template_file or not os.path.isfile(template_file)) and not probe_paths:
        print("❌ Template file não encontrado. Use --template-file ou garanta arquivos em --data-dir.")
        sys.exit(2)
    if not TABLE_NAME:
        print("❌ --layout single exige --table-name")
        sys.exit(2)

    start_time = time.time()
    qualified = f'postgres_db.{SCHEMA_NAME}."{TABLE_NAME}"'
    if is_fits and len(probe_paths) > 1:
        src_desc = f"union de {len(probe_paths)} FITS (1 por filtro/subdir)"
    else:
        src_desc = template_file
    print(
        f"🧱 [{start_time}] Criando tabela única {SCHEMA_NAME}.{TABLE_NAME} "
        f"a partir de: {src_desc} (format={INPUT_FORMAT})"
    )
    try:
        with duckdb.connect() as con:
            con.execute("install postgres;")
            con.execute("load postgres;")
            con.execute(f"attach '{PG_CONN}' as postgres_db (type postgres, schema '{SCHEMA_NAME}');")
            con.execute(f"create schema if not exists postgres_db.{SCHEMA_NAME}")
            if is_fits and len(probe_paths) > 1:
                empty = _union_fits_empty_dataframe(probe_paths, FITS_HDU)
                con.register("input_template", empty)
                src = "input_template"
            else:
                path = template_file or (probe_paths[0] if probe_paths else None)
                src = duck_source_sql_or_register(con, path, relation_name="input_template")
            con.execute(
                f"create table if not exists {qualified} as "
                f"select * from {src} limit 0"
            )
        end_time = time.time()
        print(f"✅ [{end_time}] Tabela pronta: {SCHEMA_NAME}.{TABLE_NAME} "
              f"em {end_time - start_time:.2f}s")
        if COLUMN_DESCRIPTIONS:
            cols = _fetch_pg_table_columns(PG_CONN, SCHEMA_NAME, TABLE_NAME)
            n = apply_column_comments(
                schema_name=SCHEMA_NAME,
                table_name=TABLE_NAME,
                columns=cols,
                descriptions=COLUMN_DESCRIPTIONS,
                pg_conn=PG_CONN,
            )
            print(f"✅ Comments de coluna aplicados: {n}/{len(cols)}")
    except Exception as e:
        print(f"❌ Erro ao criar tabela única: {e}")
        sys.exit(2)


# FUNCTION TO LOAD ONE FILE (parquet or fits) TO ONLY ONE TABLE
def copy_file_to_postgres(input_file):
    """Ingere um arquivo em SCHEMA.TABLE (layout single); TX atômica no Postgres."""
    file_path = os.path.join(DATA_DIR, input_file)
    start_time = time.time()
    dest = f'{SCHEMA_NAME}.{TABLE_NAME}'
    rec = {
        "file": input_file,
        "status": "failed",
        "dest": dest,
        "elapsed_s": None,
        "error": None,
    }
    try:
        with duckdb.connect() as con:
            con.execute("install postgres;")
            con.execute("load postgres;")
            con.execute(f"attach '{PG_CONN}' as postgres_db (type postgres, schema '{SCHEMA_NAME}');")
            _pg_tx(con, "BEGIN")
            try:
                src = duck_source_sql_or_register(con, file_path, relation_name="input_src")
                if (INPUT_FORMAT or "parquet").lower() == "fits":
                    # Alinha ao schema físico: arquivos FITS podem diferir (ex. flags 1 vs 2)
                    dest_cols = _get_dest_table_columns()
                    src_cols = [r[0] for r in con.execute("describe select * from input_src").fetchall()]
                    sql = _aligned_insert_select_sql("input_src", dest_cols, src_cols)
                    con.execute(sql)
                else:
                    con.execute(
                        f'insert into postgres_db.{SCHEMA_NAME}."{TABLE_NAME}" '
                        f"select * from {src}"
                    )
                _pg_tx(con, "COMMIT")
            except Exception:
                try:
                    _pg_tx(con, "ROLLBACK")
                except Exception:
                    pass
                raise
        rec["status"] = "ok"
        rec["error"] = None
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)
    except Exception as e:
        rec["status"] = "failed"
        rec["error"] = str(e)
        rec["elapsed_s"] = time.time() - start_time
        return _record_ingest_result(rec)


# Alias legado
copy_parquet_to_postgres = copy_file_to_postgres


def main():
    global PG_CONN, SCHEMA_NAME, TABLE_NAME, DATA_DIR, MAX_WORKERS, ROUTE_BY_TRACT, USE_INSERT_GROUPS, GROUPS_FLAT, GROUP_COLUMN_MAP, ID_TRANSFORM, ID_BASE, COLUMN_DESCRIPTIONS
    global INGEST_LOG_LEVEL, INGEST_REPORT_DIR, INPUT_FORMAT, FITS_HDU, COLUMN_NAMES_MODE

    args = parse_args()

    if args.create_temp_data:
        generate_temp_parquet_copies()
        return

    layout = getattr(args, "layout", "groups") or "groups"
    layout_is_group = layout in ("groups", "groups_flat")
    ROUTE_BY_TRACT = layout == "groups"
    GROUPS_FLAT = layout == "groups_flat"
    USE_INSERT_GROUPS = layout_is_group

    INPUT_FORMAT = (getattr(args, "input_format", None) or "parquet").lower()
    FITS_HDU = int(getattr(args, "fits_hdu", 1) or 1)
    COLUMN_NAMES_MODE = (getattr(args, "column_names_mode", None) or "camel").lower()
    if layout_is_group and INPUT_FORMAT != "parquet":
        print(f"Erro: layout={layout} só aceita --format parquet.")
        sys.exit(2)
    if INPUT_FORMAT == "fits" and layout != "single":
        print("Erro: --format fits exige --layout single.")
        sys.exit(2)

    if layout_is_group and not args.dp:
        print(f"Erro: --layout {layout} exige --dp (DP0, DP1_MOCK ou DP2).")
        print("Ex.: ... --dp DP2 --schema-name SCHEMA --data-dir /caminho --max-workers N")
        sys.exit(2)
    if layout == "single" and not args.table_name:
        print("Erro: --layout single exige --table-name.")
        sys.exit(2)

    # view_name só importa ao criar view; create/ingest não devem ser bloqueados
    view_name = getattr(args, "view_name", None)
    if not view_name:
        view_name = "object" if layout_is_group else (
            str(args.table_name).lower() if args.table_name else "object"
        )
    args.view_name = view_name
    if getattr(args, "create_consolidated_view", False) and layout == "single":
        if view_name == "object" and str(args.table_name) not in ("Object", "object"):
            print(
                f"Erro: recusando --view-name=object para --table-name={args.table_name} "
                "(evita sobrescrever a view Object do schema)."
            )
            sys.exit(2)
        # Identificadores são criados com aspas: "SSObject" ≠ "ssobject" (OK).
        # Colisão só se o nome for exatamente o mesmo (ex. table=visit_summary e view=visit_summary).
        if args.table_name and str(view_name) == str(args.table_name):
            print(
                f"Erro: view_name={view_name!r} é idêntico a table={args.table_name!r}. "
                "No Postgres a view não pode ter o mesmo nome da tabela. "
                "Omita a view ou use outro view_name (ex.: visitsummary)."
            )
            sys.exit(2)

    required = [
        ("schema_name", args.schema_name),
        ("data_dir", args.data_dir),
        ("max_workers", args.max_workers),
    ]

    missing = [name for name, val in required if val is None]

    if missing:
        print("Insufficient arguments")
        print(
            "Uso (LSST grupos): ... --layout groups --dp DP2 --schema-name S "
            "--data-dir DIR --max-workers N"
        )
        print(
            "Uso (tabela única): ... --layout single --table-name T --schema-name S "
            "--data-dir DIR --max-workers N"
        )
        print("Ou:  load_parquet_file_to_pg_one_table.py --create-temp-data")
        sys.exit(2)

    SCHEMA_NAME = args.schema_name
    TABLE_NAME = args.table_name
    MAX_WORKERS = args.max_workers
    PG_CONN = args.pg_conn
    DATA_DIR = args.data_dir
    INGEST_LOG_LEVEL = getattr(args, "ingest_log_level", None) or "errors"
    if layout_is_group:
        GROUP_COLUMN_MAP = GROUP_COLUMN_MAP[args.dp]
    else:
        GROUP_COLUMN_MAP = {}

    ID_TRANSFORM = args.id_transform
    ID_BASE = args.id_base
    if ID_TRANSFORM != "none":
        if not layout_is_group:
            print("❌ --id-transform só se aplica a --layout groups ou groups_flat")
            sys.exit(2)
        if not getattr(args, "allow_id_transform", False):
            print(
                f"❌ --id-transform={ID_TRANSFORM} exige --allow-id-transform "
                "(uso declarado / PoC). Em produção omita a flag (default none)."
            )
            sys.exit(2)
        print(
            f"⚠️  AVISO: --id-transform={ID_TRANSFORM} altera objectId "
            f"(PoC/teste). Em produção use none (default / omita a flag)."
        )

    desc_path = None
    COLUMN_DESCRIPTIONS = {}
    if layout_is_group:
        desc_path = resolve_column_descriptions_path(args.dp, args.column_descriptions)
    elif args.column_descriptions:
        # layout=single: só via --column-descriptions / perfil INI (sem default por dp)
        desc_path = args.column_descriptions
    if desc_path:
        COLUMN_DESCRIPTIONS = load_column_descriptions(desc_path)
        if not COLUMN_DESCRIPTIONS:
            print(f"⚠️  Nenhuma descrição de coluna carregada de: {desc_path}")
        else:
            print(f"📝 CSV de descrições: {desc_path} ({len(COLUMN_DESCRIPTIONS)} colunas)")

    global TRACT_TABLE_MAP
    if layout == "groups":
        TRACT_TABLE_MAP = build_tract_table_map_from_files(max_per_table=10)

    print(
        f"📐 layout={layout} format={INPUT_FORMAT} names={COLUMN_NAMES_MODE}"
        + (f" dp={args.dp}" if args.dp else f" table={TABLE_NAME}")
        + (f" fits_hdu={FITS_HDU}" if INPUT_FORMAT == "fits" else "")
    )

    def _require_groups(action: str):
        if layout not in ("groups", "groups_flat"):
            print(f"❌ {action} só se aplica a --layout groups ou groups_flat (Object LSST).")
            sys.exit(2)

    if args.create_tables:
        if layout == "single":
            create_single_table_from_template()
        else:
            create_tables_from_template(partition_by_tract=layout == "groups")
        return

    if args.create_pk_in_parallel:
        _require_groups("--create-pk-in-parallel")
        create_pk_on_partitions_in_parallel(
            schema_name=SCHEMA_NAME,
            pk_column=args.pk_column,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            pg_max_parallel_workers=args.pg_max_parallel_workers,
            pg_maintenance_work_mem=args.pg_maintenance_work_mem,
        )
        return

    if args.drop_pk_in_parallel:
        _require_groups("--drop-pk-in-parallel")
        drop_pk_on_partitions_in_parallel(
            schema_name=SCHEMA_NAME,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            pg_max_parallel_workers=args.pg_max_parallel_workers,
            pg_maintenance_work_mem=args.pg_maintenance_work_mem,
        )
        return

    if args.create_consolidated_view:
        if layout == "single":
            create_single_table_view(
                schema_name=SCHEMA_NAME,
                table_name=args.table_name,
                view_name=args.view_name,
                pg_conn=PG_CONN,
                normalize_names=args.view_normalize_names,
            )
        else:
            create_consolidated_view(
                schema_name=SCHEMA_NAME,
                view_name=args.view_name,
                pg_conn=PG_CONN,
                normalize_names=args.view_normalize_names,
            )
        return

    if args.build_tract_footprints:
        _require_groups("--build-tract-footprints")
        build_tract_footprints(
            schema_name=SCHEMA_NAME,
            pg_conn=PG_CONN,
            source=args.footprints_source,
            footprints_csv=args.footprints_csv,
        )
        return

    if args.create_thin_views:
        _require_groups("--create-thin-views")
        create_thin_views(
            schema_name=SCHEMA_NAME,
            pg_conn=PG_CONN,
            normalize_names=args.view_normalize_names,
        )
        return

    if args.create_q3c_indexes:
        create_q3c_indexes_on_group00(
            schema_name=SCHEMA_NAME,
            ra_col=args.q3c_ra_col,
            dec_col=args.q3c_dec_col,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            table_name=args.table_name if layout == "single" else None,
        )
        return

    if args.create_mag_indexes:
        bands = [b.strip() for b in str(args.mag_index_bands).split(",") if b.strip()]
        create_mag_indexes_on_partitions(
            schema_name=SCHEMA_NAME,
            bands=bands,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            table_name=args.table_name if layout == "single" else None,
        )
        return

    if args.create_btree_indexes:
        if not args.btree_columns:
            print("❌ --create-btree-indexes exige --btree-columns (ex.: g_psfMag,r_psfMag)")
            sys.exit(2)
        cols = [c.strip() for c in str(args.btree_columns).split(",") if c.strip()]
        create_btree_indexes_on_columns(
            schema_name=SCHEMA_NAME,
            columns=cols,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            partial_not_null=bool(args.btree_partial_not_null),
            table_name=args.table_name if layout == "single" else None,
        )
        return

    if args.create_pgsphere_indexes:
        create_pgsphere_indexes_on_group00(
            schema_name=SCHEMA_NAME,
            ra_col=args.pgs_ra_col,
            dec_col=args.pgs_dec_col,
            max_workers=MAX_WORKERS or 4,
            pg_conn=PG_CONN,
            pg_max_parallel_workers=args.pg_max_parallel_workers,
            pg_maintenance_work_mem=args.pg_maintenance_work_mem,
            table_name=args.table_name if layout == "single" else None,
        )
        return

    if not os.path.isdir(DATA_DIR):
        print(f"❌ DATA_DIR não existe ou não é diretório: {DATA_DIR}")
        sys.exit(2)


    parquet_files = list_input_files(DATA_DIR)
    wanted_list = getattr(args, "input_files", None) or getattr(args, "parquet_files", None)
    if wanted_list:
        wanted = {listed_input_name(DATA_DIR, n) for n in wanted_list}
        missing = sorted(wanted - set(parquet_files))
        if missing:
            print(f"❌ Arquivo(s) não encontrado(s) em DATA_DIR: {', '.join(missing)}")
            sys.exit(2)
        parquet_files = [f for f in parquet_files if f in wanted]
    parquet_files.sort()

    if not parquet_files:
        exts = ", ".join(input_extensions())
        print(f"❌ Nenhum arquivo ({exts}) para ingerir em {DATA_DIR}")
        sys.exit(2)

    if args.ingest_report_dir:
        INGEST_REPORT_DIR = args.ingest_report_dir
    else:
        ts = time.strftime("%Y%m%dT%H%M%S")
        INGEST_REPORT_DIR = os.path.join("reports", SCHEMA_NAME, f"ingest_{ts}")
    os.makedirs(INGEST_REPORT_DIR, exist_ok=True)
    # Truncate JSONL for this run
    jsonl_path = os.path.join(INGEST_REPORT_DIR, "ingest_files.jsonl")
    with open(jsonl_path, "w", encoding="utf-8"):
        pass

    start_time = time.time()
    print(
        f"🚀 Ingestão: {len(parquet_files)} arquivo(s) | format={INPUT_FORMAT} | "
        f"workers={MAX_WORKERS} | log={INGEST_LOG_LEVEL} | report={INGEST_REPORT_DIR}",
        flush=True,
    )

    _reset_ingest_progress(len(parquet_files))
    worker = insert_groups_partitioned_by_tract if USE_INSERT_GROUPS else copy_file_to_postgres
    with concurrent.futures.ThreadPoolExecutor(max_workers=MAX_WORKERS) as executor:
        results = list(executor.map(worker, parquet_files))
    end_time = time.time()
    elapsed_time = end_time - start_time
    # Garante newline após a última linha de progresso (\r)
    print(flush=True)

    write_ingest_batch_summary(results, INGEST_REPORT_DIR)
    failed = [r for r in results if r.get("status") == "failed"]
    if failed:
        print(
            f"❌ Importação terminou com {len(failed)} falha(s) "
            f"em {elapsed_time:.2f}s — veja failed_files.txt",
            flush=True,
        )
        sys.exit(1)
    print(f"✅ Importação finalizada: {len(results)} ok em {elapsed_time:.2f}s", flush=True)

if __name__ == "__main__":

    main()
