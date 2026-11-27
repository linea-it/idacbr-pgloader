import argparse
import csv
import glob
import os
import re
from typing import Iterable, List, Dict, Any, Tuple

try:
    import matplotlib.pyplot as plt  # optional, only when --plot
except Exception:
    plt = None


# Regex patterns for known log lines
PATTERNS = [
    # General ingestion start/end
    (re.compile(r"^🚀 \[(?P<ts>[0-9.]+)\] Iniciando importação de (?P<total_files>\d+) arquivos\.\.\.$"),
     lambda m: {"event": "ingestion_start", "ts": m.group("ts"), "total_files": m.group("total_files")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] Importação finalizada em (?P<duration>[0-9.]+) segundos!$"),
     lambda m: {"event": "ingestion_done", "ts": m.group("ts"), "duration_sec": m.group("duration")}),

    # Per-file copy into single table
    (re.compile(r"^🔄 \[(?P<ts>[0-9.]+)\] Iniciando importação: (?P<file>.+) -> (?P<table>.+)$"),
     lambda m: {"event": "file_start", "ts": m.group("ts"), "file": m.group("file"), "table": m.group("table")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] Concluído: (?P<file>.+) -> (?P<table>.+) em (?P<duration>[0-9.]+) segundos$"),
     lambda m: {"event": "file_done", "ts": m.group("ts"), "file": m.group("file"), "table": m.group("table"), "duration_sec": m.group("duration")}),

    # Partitioned by tract, per group
    (re.compile(r"^🔄 \[(?P<ts>[0-9.]+)\] Inserindo grupo (?P<group>\w+): (?P<file>.+) -> (?P<qualified>.+)$"),
     lambda m: {"event": "group_insert_start", "ts": m.group("ts"), "group": m.group("group"), "file": m.group("file"), "qualified": m.group("qualified")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] Concluído importação do arquivo: (?P<file>.+) -> (?P<qualified>.+) em (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "group_insert_done", "ts": m.group("ts"), "file": m.group("file"), "qualified": m.group("qualified"), "duration_sec": m.group("duration")}),

    # Create tables
    (re.compile(r"^🧱 \[(?P<ts>[0-9.]+)\] Criando tabelas .* no schema (?P<schema>\w+) .*"),
     lambda m: {"event": "create_tables_start", "ts": m.group("ts"), "schema": m.group("schema")}),
    (re.compile(r"^✅ Criação de tabelas .* concluída em (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "create_tables_done", "duration_sec": m.group("duration")}),

    # PK create/remove (batch)
    (re.compile(r"^🔧 \[(?P<ts>[0-9.]+)\] Iniciando criação de PKs em paralelo no schema (?P<schema>\S+) \(colunas?: (?P<pk_column>[^)]+)\)$"),
     lambda m: {"event": "pk_create_start", "ts": m.group("ts"), "schema": m.group("schema"), "pk_column": m.group("pk_column")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] PK criada em todas as partições\. Duração: (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "pk_create_done", "ts": m.group("ts"), "duration_sec": m.group("duration")}),
    (re.compile(r"^⚠️ \[(?P<ts>[0-9.]+)\] Finalizado com (?P<count>\d+) erros na criação de PK\. Duração: (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "pk_create_done_with_errors", "ts": m.group("ts"), "errors": m.group("count"), "duration_sec": m.group("duration")}),

    (re.compile(r"^🧹 \[(?P<ts>[0-9.]+)\] Iniciando remoção de PKs em paralelo no schema (?P<schema>\S+)$"),
     lambda m: {"event": "pk_drop_start", "ts": m.group("ts"), "schema": m.group("schema")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] Remoção de PK concluída em todas as partições\. Duração: (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "pk_drop_done", "ts": m.group("ts"), "duration_sec": m.group("duration")}),
    (re.compile(r"^⚠️ \[(?P<ts>[0-9.]+)\] Finalizado com (?P<count>\d+) erros na remoção de PK\. Duração: (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "pk_drop_done_with_errors", "ts": m.group("ts"), "errors": m.group("count"), "duration_sec": m.group("duration")}),

    # Q3C indexes (batch)
    (re.compile(r"^🧭 \[(?P<ts>[0-9.]+)\] Iniciando criação de índices Q3C em (?P<schema>\S+) \((?P<group>[^)]+)\) usando colunas (?P<cols>.+)$"),
     lambda m: {"event": "q3c_create_start", "ts": m.group("ts"), "schema": m.group("schema"), "group": m.group("group"), "message": f"cols={m.group('cols')}"}),
    (re.compile(r"^✅ Q3C idx criado: (?P<schema>[^.]+)\.\"(?P<table>[^\"]+)\" -> (?P<index>\S+)$"),
     lambda m: {"event": "q3c_index_created", "schema": m.group("schema"), "table": m.group("table"), "message": m.group("index")}),
    (re.compile(r"^✅ \[(?P<ts>[0-9.]+)\] Índices Q3C criados em todas as partições (?P<group>\S+)\. Duração: (?P<duration>[0-9.]+)s$"),
     lambda m: {"event": "q3c_create_done", "ts": m.group("ts"), "group": m.group("group"), "duration_sec": m.group("duration")}),
    (re.compile(r"^❌ Erro ao preparar criação de índices Q3C: (?P<message>.*)$"),
     lambda m: {"event": "q3c_create_error", "message": m.group("message")}),

    # Errors (generic catch)
    (re.compile(r"^❌ (?P<message>.*)$"),
     lambda m: {"event": "error", "message": m.group("message")}),
]


CSV_FIELDS = [
    "source_file",
    "file_datetime",
    "file_date",
    "file_time",
    "event",
    "ts",
    "duration_sec",
    "total_files",
    "file",
    "table",
    "schema",
    "group",
    "qualified",
    "pk_column",
    "errors",
    "message",
]


TS_IN_NAME_RX = re.compile(r"(\d{4}-\d{2}-\d{2})T(\d{2})(\d{2})(\d{2})")

def _extract_file_dt(path: str) -> Tuple[str, str, str]:
    base = os.path.basename(path)
    m = TS_IN_NAME_RX.search(base)
    if not m:
        return "", "", ""
    d, hh, mm, ss = m.groups()
    return f"{d}T{hh}:{mm}:{ss}", d, f"{hh}:{mm}:{ss}"

def _extract_schema_from_path(path: str) -> str:
    parts = path.split(os.sep)
    try:
        i = parts.index("reports")
        if i + 1 < len(parts):
            return parts[i + 1]
    except ValueError:
        pass
    return ""

def iter_logs(paths: List[str]) -> Iterable[Dict[str, Any]]:
    for path in paths:
        try:
            with open(path, "r", encoding="utf-8", errors="ignore") as f:
                file_dt, file_d, file_t = _extract_file_dt(path)
                schema_from_path = _extract_schema_from_path(path)
                for line in f:
                    line = line.rstrip("\n")
                    for rx, builder in PATTERNS:
                        m = rx.match(line)
                        if m:
                            rec = {"source_file": path}
                            if file_dt:
                                rec.update({
                                    "file_datetime": file_dt,
                                    "file_date": file_d,
                                    "file_time": file_t,
                                })
                            if schema_from_path:
                                rec.setdefault("schema", schema_from_path)
                            rec.update(builder(m))
                            yield rec
                            break
        except Exception as e:
            file_dt, file_d, file_t = _extract_file_dt(path)
            schema_from_path = _extract_schema_from_path(path)
            rec = {"source_file": path, "event": "error", "message": f"failed to read: {e}"}
            if file_dt:
                rec.update({
                    "file_datetime": file_dt,
                    "file_date": file_d,
                    "file_time": file_t,
                })
            if schema_from_path:
                rec["schema"] = schema_from_path
            yield rec


def resolve_inputs(input_args: List[str]) -> List[str]:
    files: List[str] = []
    for arg in input_args:
        if os.path.isdir(arg):
            for root, _, fnames in os.walk(arg):
                for fn in fnames:
                    if fn.endswith((".rec", ".log", ".out")):
                        files.append(os.path.join(root, fn))
        else:
            expanded = glob.glob(arg)
            if expanded:
                files.extend(expanded)
            else:
                files.append(arg)
    # Ensure unique and deterministic order
    files = sorted(set(files))
    return files


def main():
    parser = argparse.ArgumentParser(description="Parse logs and generate CSV report")
    parser.add_argument("--input", "-i", nargs="+", help="Log files or directories (.rec/.log) to parse")
    parser.add_argument("--output", "-o", help="Output CSV path")
    parser.add_argument("--plot", action="store_true", help="Plot charts from the generated CSV")
    parser.add_argument("--csv", help="Input CSV for plotting (skip re-parsing the logs)")
    parser.add_argument("--outdir", default="./reports/plots", help="Chart output directory")
    parser.add_argument("--metric", choices=["mean", "median", "p95", "count"], default="median", help="Metric for *_done event charts (only with --x-axis date)")
    parser.add_argument("--x-axis", choices=["datetime", "date"], default="datetime", help="Chart X axis: datetime (one point per run) or date (aggregated)")
    parser.add_argument("--connect-lines", action="store_true", help="With --x-axis=datetime, connect the points")
    parser.add_argument("--pk-samples", help="File of timestamp and count samples (psql text or CSV timestamp,count)")
    parser.add_argument("--pk-samples-format", choices=["auto", "psql", "csv"], default="auto", help="Format of the PK sample file")
    # Q3C samples will default to the known crescimento file and always try to plot
    parser.add_argument("--q3c-samples", default="reports/crescimento_quantidade_regsitros.txt", help="Row-count history to join with q3c (psql '|' or CSV timestamp,count)")
    parser.add_argument("--q3c-samples-format", choices=["auto", "psql", "csv"], default="auto", help="Format of the Q3C sample file")
    # Text projections (no charts)
    parser.add_argument("--project", action="store_true", help="Project durations from count milestones and *_done rows in the CSV")
    parser.add_argument("--target-records", type=float, nargs='*', default=[40_000_000_000], help="Target row counts to project (e.g. 4e10 8e10)")
    parser.add_argument("--project-last", type=int, default=0, help="Use only the last K points per event (0 = all)")
    # Augment counts into a cleaned CSV
    parser.add_argument("--augment-counts", action="store_true", help="Add a records_count column from the TXT milestones")
    parser.add_argument("--input-csv", help="Input CSV to augment (e.g. reports/teste5_summary_cleaned.csv)")
    parser.add_argument("--output-csv", help="Output CSV with the extra records_count column")
    args = parser.parse_args()

    # Determine mode: parse+csv, plot-only, or parse+csv+plot
    if (args.input and not args.output) or (args.output and not args.input):
        parser.error("--input e --output devem ser usados juntos para gerar CSV")

    if args.input and args.output:
        inputs = resolve_inputs(args.input)
        rows = list(iter_logs(inputs))

        with open(args.output, "w", newline="", encoding="utf-8") as csvfile:
            writer = csv.DictWriter(csvfile, fieldnames=CSV_FIELDS)
            writer.writeheader()
            for r in rows:
                writer.writerow({k: r.get(k, "") for k in CSV_FIELDS})

        print(f"✅ Report gerado: {args.output} ({len(rows)} linhas)")

    if args.plot or args.project or args.augment_counts:
        if plt is None:
            # Para --project não precisamos de matplotlib; só exigimos quando de fato plotar
            if args.plot:
                raise SystemExit("matplotlib não disponível. Instale com: uv pip install matplotlib")

        csv_path = args.csv or args.output
        if args.plot or args.project:
            if not csv_path:
                parser.error("Para --plot forneça --csv ou gere antes com --input/--output")
        if args.plot:
            os.makedirs(args.outdir, exist_ok=True)

        # Load CSV (when plotting/projecting)
        data: List[Dict[str, str]] = []
        if args.plot or args.project:
            with open(csv_path, "r", encoding="utf-8") as f:
                reader = csv.DictReader(f)
                for row in reader:
                    data.append(row)

        # Filter *_done events
        done = [r for r in data if r.get("event", "").endswith("_done")] if data else []
        # Cast types
        for r in done:
            try:
                r["duration_sec"] = float(r.get("duration_sec") or 0.0)
            except Exception:
                r["duration_sec"] = 0.0

        from collections import defaultdict

        # Utilitário: parse de samples (psql/CSV) usado tanto para gráficos quanto projeções
        def _parse_samples_file(path: str, fmt: str):
            samples_local = []
            if not path or not os.path.exists(path):
                return samples_local
            def parse_psql_line(line: str):
                if '|' not in line:
                    return None
                parts = [p.strip() for p in line.split('|') if p.strip()]
                if len(parts) < 2:
                    return None
                ts = parts[0]
                try:
                    cnt = int(parts[-1])
                except Exception:
                    return None
                return (ts.replace(' ', 'T'), cnt)
            with open(path, 'r', encoding='utf-8', errors='ignore') as sf:
                for line in sf:
                    line = line.strip()
                    if not line:
                        continue
                    rec = None
                    if fmt in ("auto", "psql"):
                        rec = parse_psql_line(line)
                    if rec is None and fmt in ("auto", "csv"):
                        sep = ',' if ',' in line else (';' if ';' in line else None)
                        if sep:
                            try:
                                ts, cnt = line.split(sep)
                                rec = (ts.strip(), int(cnt.strip()))
                            except Exception:
                                rec = None
                    if rec:
                        samples_local.append(rec)
            return samples_local

        if args.augment_counts:
            # Enriquecimento de CSV com coluna records_count
            in_csv = args.input_csv
            out_csv = args.output_csv
            if not in_csv or not out_csv:
                raise SystemExit("--augment-counts requer --input-csv e --output-csv")
            milestones = _parse_samples_file(args.q3c_samples, args.q3c_samples_format)
            milestones = sorted(dict(milestones).items(), key=lambda x: x[0])
            if not milestones:
                raise SystemExit("Sem marcos no arquivo de contagem (q3c-samples).")
            mtimes = [t for t,_ in milestones]
            from bisect import bisect_right
            # Carrega CSV de entrada, detecta timestamp
            rows_in: List[Dict[str,str]] = []
            with open(in_csv, 'r', encoding='utf-8') as f:
                rdr = csv.DictReader(f)
                fieldnames = rdr.fieldnames or []
                for r in rdr:
                    rows_in.append(r)
            # Determina timestamp por linha
            def row_ts(r: Dict[str,str]) -> str:
                dt = r.get('file_datetime')
                if dt and dt.strip():
                    return dt.strip()
                d = (r.get('file_date') or '').strip()
                t = (r.get('file_time') or '').strip()
                if d and t:
                    return f"{d}T{t}"
                return ''
            # Ordena por timestamp e faz forward-fill
            rows_sorted = sorted(rows_in, key=lambda r: row_ts(r) or '')
            last_cnt = None
            for r in rows_sorted:
                dt = row_ts(r)
                if dt:
                    i = bisect_right(mtimes, dt) - 1
                    if i >= 0:
                        last_cnt = milestones[i][1]
                    else:
                        last_cnt = milestones[0][1]
                # forward-fill se dt ausente
                r['records_count'] = str(last_cnt if last_cnt is not None else '')
            # Escreve saída preservando colunas + nova
            out_fields = list((rows_in[0].keys() if rows_in else []))
            if 'records_count' not in out_fields:
                out_fields.append('records_count')
            with open(out_csv, 'w', newline='', encoding='utf-8') as f:
                w = csv.DictWriter(f, fieldnames=out_fields)
                w.writeheader()
                for r in rows_sorted:
                    w.writerow({k: r.get(k, '') for k in out_fields})
            print(f"✅ CSV enriquecido gerado em: {out_csv} (linhas: {len(rows_sorted)})")
            return

        if args.project:
            # Carrega marcos de quantidade
            milestones = _parse_samples_file(args.q3c_samples, args.q3c_samples_format)
            milestones = sorted(dict(milestones).items(), key=lambda x: x[0])  # dedup e ordena
            if not milestones:
                print("⚠️ Sem marcos de contagem (q3c-samples); projeção não realizada.")
            else:
                # Mapeia datetime -> durações por evento
                from bisect import bisect_right
                def project_for_event(event_name: str, label: str):
                    series = sorted([(r.get("file_datetime") or (r.get("file_date")+"T00:00:00"), r["duration_sec"]) for r in done if r.get("event") == event_name and (r.get("file_datetime") or r.get("file_date"))], key=lambda x: x[0])
                    if not series:
                        print(f"⚠️ Sem dados de {label} para projetar.")
                        return
                    times = [t for t,_ in series]
                    vals = [v for _,v in series]
                    # aplica janela recente se solicitado
                    if args.project_last and len(times) > args.project_last:
                        times = times[-args.project_last:]
                        vals = vals[-args.project_last:]
                    sample_times = [s[0] for s in milestones]
                    counts = []
                    # Para PK, usar delta entre marcos; para outros, usar acumulado
                    for t in times:
                        i = bisect_right(sample_times, t) - 1
                        if i >= 0:
                            if event_name == "pk_create_done":
                                # delta entre marcos: N_k - N_{k-1}
                                if i - 1 >= 0:
                                    delta = milestones[i][1] - milestones[i-1][1]
                                else:
                                    delta = milestones[i][1]
                                counts.append(max(int(delta), 1))
                            else:
                                counts.append(milestones[i][1])
                        else:
                            counts.append(milestones[0][1])
                    # Ajuste linear T = a + b*N
                    import numpy as np
                    Ns = np.array(counts, dtype=float)
                    Ts = np.array(vals, dtype=float)
                    def fit_linear_nonneg(Ns_in, Ts_in):
                        A = np.vstack([Ns_in, np.ones_like(Ns_in)]).T
                        b_slope, a_intercept = np.linalg.lstsq(A, Ts_in, rcond=None)[0]
                        if b_slope < 0:
                            b_slope = 0.0
                            a_intercept = float(Ts_in.mean()) if len(Ts_in) else 0.0
                        yhat = a_intercept + b_slope * Ns_in
                        ss_res = np.sum((Ts_in - yhat) ** 2)
                        ss_tot = np.sum((Ts_in - Ts_in.mean()) ** 2) if len(Ts_in) > 1 else 0.0
                        r2_local = 1.0 - ss_res/ss_tot if ss_tot > 0 else 1.0
                        return a_intercept, b_slope, r2_local

                    if len(Ns) >= 2 and np.any(Ns != Ns[0]):
                        a_intercept, b_slope, r2 = fit_linear_nonneg(Ns, Ts)
                    else:
                        # Dados insuficientes; utiliza média como intercepto e slope 0
                        b_slope, a_intercept, r2 = 0.0, float(Ts.mean()) if len(Ts) else 0.0, 1.0
                    # Fallback para modelo logarítmico se linear muito fraco e janela recente aplicada ou solicitado
                    used_model = 'linear'
                    if (args.project_last and r2 < 0.3) or (r2 < 0.2):
                        # T = a + b*log10(N)
                        Nlog = np.log10(np.maximum(Ns, 1.0))
                        a2, b2, r2log = fit_linear_nonneg(Nlog, Ts)
                        if r2log > r2:
                            a_intercept, b_slope, r2 = a2, b2, r2log
                            used_model = 'log10'
                    model_str = 'a + b*N' if used_model == 'linear' else 'a + b*log10(N)'
                    # Projeção derivada por batch para PK: estima tempo total até N
                    if event_name == "pk_create_done":
                        # calcula delta típico (mediana) entre marcos recentes
                        deltas = []
                        for j in range(1, len(milestones)):
                            deltas.append(max(milestones[j][1] - milestones[j-1][1], 1))
                        if deltas:
                            deltas_sorted = sorted(deltas)
                            mid = len(deltas_sorted)//2
                            if len(deltas_sorted) % 2:
                                delta_typ = float(deltas_sorted[mid])
                            else:
                                delta_typ = (deltas_sorted[mid-1] + deltas_sorted[mid]) / 2.0
                            # tempo típico por batch a partir do modelo ajustado usando N_eff = delta_typ
                            if used_model == 'linear':
                                t_batch = a_intercept + b_slope * delta_typ
                            else:
                                import numpy as np
                                t_batch = a_intercept + b_slope * float(np.log10(max(delta_typ, 1.0)))
                            print("\nResumo PK por batch (estimado):")
                            print(f"  delta_típico ≈ {delta_typ:,.0f} registros | tempo_médio_batch ≈ {t_batch:,.0f}s ({t_batch/3600.0:.2f}h)")
                            print("  Projeção de tempo total até N (≈ (N/delta) * tempo_batch):")
                            for target in args.target_records:
                                batches = float(target) / delta_typ
                                Ttot = t_batch * batches
                                print(f"    N={int(target):,}: batches≈{batches:,.1f} -> {Ttot:,.0f}s | {Ttot/3600.0:.2f}h | {Ttot/86400.0:.2f}d")
                            print()
                        # Não imprimir projeção por execução típica baseada em delta médio
                        return
                    else:
                        # Para Q3C mantemos a projeção direta acumulada
                        print(f"Projeções para {label} (T = {model_str}): a={a_intercept:.2f}, b={b_slope:.6e}")
                        for target in args.target_records:
                            if used_model == 'linear':
                                Tsec = a_intercept + b_slope * float(target)
                            else:
                                Tsec = a_intercept + b_slope * float(np.log10(max(target, 1.0)))
                            hrs = Tsec / 3600.0
                            days = hrs / 24.0
                            print(f"  N={int(target):,}: {Tsec:,.0f}s | {hrs:,.2f}h | {days:,.2f}d  (R^2={r2:.4f}, modelo={used_model})")

                # create_pk_done (PKs)
                project_for_event("pk_create_done", "PK (create_pk_done)")
                # q3c_create_done (Q3C)
                project_for_event("q3c_create_done", "Q3C (q3c_create_done)")

        if not args.plot:
            # Se somente projeção foi pedida, encerramos aqui
            return

        if args.x_axis == "datetime":
            # Discrete points per execution using file_datetime
            per_event: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
            for r in done:
                dt = r.get("file_datetime", "")
                if not dt:
                    # fallback to date
                    dt = (r.get("file_date") or "") + "T00:00:00"
                per_event[r.get("event", "")].append((dt, r["duration_sec"]))

            for event, series in per_event.items():
                series = sorted(series, key=lambda x: x[0])
                xs = [x for x, _ in series]
                ys = [y for _, y in series]
                plt.figure(figsize=(11, 4))
                if args.connect_lines:
                    plt.plot(xs, ys, marker='o', linestyle='-')
                else:
                    plt.scatter(xs, ys, marker='o')
                plt.title(f"{event} - points by datetime")
                plt.xlabel("datetime")
                plt.ylabel("seconds")
                plt.grid(True, linestyle='--', alpha=0.3)
                plt.xticks(rotation=45, ha='right')
                out_png = os.path.join(args.outdir, f"{event}_by_datetime.png")
                plt.tight_layout()
                plt.savefig(out_png)
                plt.close()

            # Stacked bar for ingestion_done + pk_create_done + q3c_create_done per execution
            # Build maps: dt -> duration
            ingest_map: Dict[str, float] = {dt: val for dt, val in per_event.get("ingestion_done", [])}
            pk_map: Dict[str, float] = {dt: val for dt, val in per_event.get("pk_create_done", [])}
            q3c_map: Dict[str, float] = {dt: val for dt, val in per_event.get("q3c_create_done", [])}
            # union of datetimes
            dts = sorted(set(list(ingest_map.keys()) + list(pk_map.keys()) + list(q3c_map.keys())))
            if dts:
                ingest_vals = [ingest_map.get(dt, 0.0) for dt in dts]
                pk_vals = [pk_map.get(dt, 0.0) for dt in dts]
                q3c_vals = [q3c_map.get(dt, 0.0) for dt in dts]
                import numpy as np
                x = np.arange(len(dts))
                plt.figure(figsize=(12, 5))
                b1 = plt.bar(x, ingest_vals, label='ingestion_done')
                b2 = plt.bar(x, pk_vals, bottom=ingest_vals, label='pk_create_done')
                b3 = plt.bar(x, q3c_vals, bottom=[i+p for i,p in zip(ingest_vals, pk_vals)], label='q3c_create_done')
                plt.xticks(x, dts, rotation=45, ha='right')
                plt.ylabel('seconds')
                plt.xlabel('datetime')
                plt.title('Stacked: ingestion_done + pk_create_done + q3c_create_done (per execution)')
                plt.grid(True, axis='y', linestyle='--', alpha=0.3)
                plt.legend()
                plt.tight_layout()
                out_png = os.path.join(args.outdir, "stacked_ingestion_pk_q3c_create_by_datetime.png")
                plt.savefig(out_png)
                plt.close()

            # If pk samples provided, cross with pk_create_done and plot timeline + trend
            if args.pk_samples:
                # Parse samples file
                samples = []  # list of (iso_datetime, count)
                def parse_psql_line(line: str):
                    # Expect a '|' separated line with timestamp and count as last column
                    if '|' not in line:
                        return None
                    parts = [p.strip() for p in line.split('|') if p.strip()]
                    if len(parts) < 2:
                        return None
                    ts = parts[0]
                    try:
                        cnt = int(parts[-1])
                    except Exception:
                        return None
                    # Normalize ts to ISO without timezone punctuation issues for labeling
                    ts_iso = ts.replace(' ', 'T')
                    return (ts_iso, cnt)

                with open(args.pk_samples, 'r', encoding='utf-8', errors='ignore') as sf:
                    for line in sf:
                        line = line.strip()
                        if not line:
                            continue
                        rec = None
                        if args.pk_samples_format in ("auto", "psql"):
                            rec = parse_psql_line(line)
                        if rec is None and args.pk_samples_format in ("auto", "csv"):
                            # try CSV timestamp,count (comma or semicolon)
                            sep = ',' if ',' in line else (';' if ';' in line else None)
                            if sep:
                                try:
                                    ts, cnt = line.split(sep)
                                    rec = (ts.strip(), int(cnt.strip()))
                                except Exception:
                                    rec = None
                        if rec:
                            samples.append(rec)

                # Deduplicate by timestamp and sort
                samples = sorted(dict(samples).items(), key=lambda x: x[0])

                # Build mapping from execution datetime -> pk_create_done duration
                pk_series = sorted(per_event.get("pk_create_done", []), key=lambda x: x[0])
                if pk_series and samples:
                    # For each pk_create_done exec, find nearest prior sample (or nearest overall if none prior)
                    from bisect import bisect_right
                    sample_times = [s[0] for s in samples]
                    # Compose timeline chart: pk duration (left axis) + count (right axis)
                    xs = [dt for dt, _ in pk_series]
                    ys_pk = [val for _, val in pk_series]
                    ys_cnt = []
                    for dt in xs:
                        i = bisect_right(sample_times, dt) - 1
                        if i >= 0:
                            ys_cnt.append(samples[i][1])
                        else:
                            # fallback: earliest sample
                            ys_cnt.append(samples[0][1])

                    import numpy as np
                    fig, ax1 = plt.subplots(figsize=(12, 5))
                    bars = ax1.bar(xs, ys_pk, color='tab:blue', alpha=0.7, label='pk_create_done (s)')
                    ax1.set_xlabel('datetime')
                    ax1.set_ylabel('pk_create_done (seconds)', color='tab:blue')
                    ax1.tick_params(axis='y', labelcolor='tab:blue')
                    ax1.grid(True, linestyle='--', alpha=0.3)
                    plt.xticks(rotation=45, ha='right')

                    ax2 = ax1.twinx()
                    line, = ax2.plot(xs, ys_cnt, color='tab:orange', linewidth=2, label='records (count)')
                    ax2.set_ylabel('records (count)', color='tab:orange')
                    ax2.tick_params(axis='y', labelcolor='tab:orange')

                    # Combined legend
                    handles = [bars, line]
                    labels = ['pk_create_done (s)', 'records (count)']
                    ax1.legend(handles, labels, loc='upper left')

                    fig.suptitle('PK Timeline: pk_create_done (bars) + records (line)')
                    fig.tight_layout(rect=[0, 0.03, 1, 0.95])
                    out_png = os.path.join(args.outdir, "pk_timeline_by_datetime.png")
                    plt.savefig(out_png)
                    plt.close()

                    # Trend: regress T (seconds) vs N (count) and overlay as fitted line on a timeline
                    pairs = [(cnt, tsec) for cnt, tsec in zip(ys_cnt, ys_pk) if cnt is not None]
                    if len(pairs) >= 2:
                        Ns = np.array([p[0] for p in pairs], dtype=float)
                        Ts = np.array([p[1] for p in pairs], dtype=float)
                        # Linear least squares fit: T = a + b*N
                        A = np.vstack([Ns, np.ones_like(Ns)]).T
                        b_slope, a_intercept = np.linalg.lstsq(A, Ts, rcond=None)[0]
                        yhat = a_intercept + b_slope * Ns
                        ss_res = np.sum((Ts - yhat) ** 2)
                        ss_tot = np.sum((Ts - Ts.mean()) ** 2) if len(Ts) > 1 else 0.0
                        r2 = 1.0 - ss_res/ss_tot if ss_tot > 0 else 1.0

                        # Projections (10B, 20B, 40B)
                        targets = [10_000_000_000, 20_000_000_000, 40_000_000_000]
                        proj = [(N, a_intercept + b_slope * N) for N in targets]

                        print("Projeções de pk_create_done (linear T=a+bN):")
                        for N, Tsec in proj:
                            hrs = Tsec / 3600.0
                            days = hrs / 24.0
                            print(f"  N={N:,}: {Tsec:,.0f}s | {hrs:,.2f}h | {days:,.2f}d")
                        print(f"Ajuste: T = {a_intercept:.2f} + {b_slope:.6e} * N  (R^2={r2:.4f})")

                        # Build fitted timeline: for each execution's count, compute T_fit
                        y_fit = a_intercept + b_slope * np.array(ys_cnt, dtype=float)

                        fig, ax1 = plt.subplots(figsize=(12, 5))
                        bars = ax1.bar(xs, ys_pk, color='tab:blue', alpha=0.7, label='pk_create_done (s)')
                        fit_line, = ax1.plot(xs, y_fit, color='tab:green', linewidth=2, label=f'tendência (R²={r2:.3f})')
                        ax1.set_xlabel('datetime')
                        ax1.set_ylabel('pk_create_done (seconds)', color='tab:blue')
                        ax1.tick_params(axis='y', labelcolor='tab:blue')
                        ax1.grid(True, linestyle='--', alpha=0.3)
                        plt.xticks(rotation=45, ha='right')

                        ax2 = ax1.twinx()
                        line_cnt, = ax2.plot(xs, ys_cnt, color='tab:orange', linewidth=2, label='records (count)')
                        ax2.set_ylabel('records (count)', color='tab:orange')
                        ax2.tick_params(axis='y', labelcolor='tab:orange')

                        handles = [bars, fit_line, line_cnt]
                        labels = ['pk_create_done (s)', 'tendência (T̂)', 'records (count)']
                        ax1.legend(handles, labels, loc='upper left')
                        fig.suptitle('PK Trend Timeline: pk_create_done (bars) + tendência (line) + records (line)')
                        fig.tight_layout(rect=[0, 0.03, 1, 0.95])
                        out_png2 = os.path.join(args.outdir, "pk_trend_timeline_by_datetime.png")
                        plt.savefig(out_png2)
                        plt.close()

            # Always try to generate Q3C trend timeline using q3c samples
            # (usa _parse_samples_file definido acima)

            q3c_samples = _parse_samples_file(args.q3c_samples, args.q3c_samples_format)
            # Build mapping from execution datetime -> q3c_create_done duration
            q3c_series = sorted(per_event.get("q3c_create_done", []), key=lambda x: x[0])
            if q3c_series and q3c_samples:
                from bisect import bisect_right
                # Deduplicate by timestamp and sort
                q3c_samples = sorted(dict(q3c_samples).items(), key=lambda x: x[0])
                sample_times = [s[0] for s in q3c_samples]
                xs = [dt for dt, _ in q3c_series]
                ys_q3c = [val for _, val in q3c_series]
                # For each q3c exec, pick nearest prior sample (or nearest overall)
                ys_cnt = []
                for dt in xs:
                    i = bisect_right(sample_times, dt) - 1
                    if i >= 0:
                        ys_cnt.append(q3c_samples[i][1])
                    else:
                        # fallback to nearest overall by absolute distance
                        # since strings compare lexicographically in ISO, use min by abs index
                        ys_cnt.append(q3c_samples[0][1])

                # Fit linear regression T = a + b*N
                try:
                    import numpy as np
                    Ns = np.array(ys_cnt, dtype=float)
                    Ts = np.array(ys_q3c, dtype=float)
                    A = np.vstack([Ns, np.ones_like(Ns)]).T
                    b_slope, a_intercept = np.linalg.lstsq(A, Ts, rcond=None)[0]
                    yhat = a_intercept + b_slope * Ns
                    ss_res = np.sum((Ts - yhat) ** 2)
                    ss_tot = np.sum((Ts - Ts.mean()) ** 2) if len(Ts) > 1 else 0.0
                    r2 = 1.0 - ss_res/ss_tot if ss_tot > 0 else 1.0
                except Exception:
                    b_slope, a_intercept, r2 = 0.0, float(np.mean(ys_q3c)) if ys_q3c else 0.0, 1.0
                    yhat = [a_intercept] * len(ys_q3c)

                # Plot bars (q3c durations) + line (counts) and trend
                fig, ax1 = plt.subplots(figsize=(12, 5))
                bars = ax1.bar(xs, ys_q3c, color='tab:blue', alpha=0.7, label='q3c_create_done (s)')
                fit_line, = ax1.plot(xs, a_intercept + b_slope * np.array(ys_cnt, dtype=float), color='tab:green', linewidth=2, label=f'tendência (R²={r2:.3f})')
                ax1.set_xlabel('datetime')
                ax1.set_ylabel('q3c_create_done (seconds)', color='tab:blue')
                ax1.tick_params(axis='y', labelcolor='tab:blue')
                ax1.grid(True, linestyle='--', alpha=0.3)
                plt.xticks(rotation=45, ha='right')

                ax2 = ax1.twinx()
                line_cnt, = ax2.plot(xs, ys_cnt, color='tab:orange', linewidth=2, label='records (count)')
                ax2.set_ylabel('records (count)', color='tab:orange')
                ax2.tick_params(axis='y', labelcolor='tab:orange')

                handles = [bars, fit_line, line_cnt]
                labels = ['q3c_create_done (s)', 'tendência (T̂)', 'records (count)']
                ax1.legend(handles, labels, loc='upper left')
                fig.suptitle('Q3C Trend Timeline: q3c_create_done (bars) + tendência (line) + records (line)')
                fig.tight_layout(rect=[0, 0.03, 1, 0.95])
                out_png_q3c = os.path.join(args.outdir, "q3c_trend_timeline_by_datetime.png")
                plt.savefig(out_png_q3c)
                plt.close()
        else:
            # Aggregated by date with metric
            g: Dict[Tuple[str, str], List[float]] = defaultdict(list)
            for r in done:
                key = (r.get("event", ""), r.get("file_date", ""))
                g[key].append(r["duration_sec"]) 

            # Aggregations
            import math
            def agg_metric(values: List[float]) -> float:
                if not values:
                    return 0.0
                vals = sorted(values)
                if args.metric == "count":
                    return float(len(vals))
                if args.metric == "mean":
                    return sum(vals) / len(vals)
                if args.metric == "median":
                    n = len(vals)
                    mid = n // 2
                    if n % 2:
                        return vals[mid]
                    return (vals[mid-1] + vals[mid]) / 2.0
                if args.metric == "p95":
                    idx = max(0, min(len(vals)-1, math.ceil(0.95 * len(vals)) - 1))
                    return vals[idx]
                return 0.0

            by_event: Dict[str, List[Tuple[str, float]]] = defaultdict(list)
            for (event, file_date), vals in g.items():
                by_event[event].append((file_date, agg_metric(vals)))

            for event, series in by_event.items():
                series = sorted(series, key=lambda x: x[0])
                dates = [d for d, _ in series]
                values = [v for _, v in series]
                plt.figure(figsize=(10, 4))
                plt.plot(dates, values, marker='o')
                plt.title(f"{event} - {args.metric}")
                plt.xlabel("date")
                plt.ylabel("seconds" if args.metric != "count" else "count")
                plt.grid(True, linestyle='--', alpha=0.3)
                plt.xticks(rotation=45, ha='right')
                out_png = os.path.join(args.outdir, f"{event}_{args.metric}.png")
                plt.tight_layout()
                plt.savefig(out_png)
                plt.close()
        print(f"✅ Plots gerados em: {args.outdir}")


if __name__ == "__main__":
    main()
