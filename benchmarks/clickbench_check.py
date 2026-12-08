#!/usr/bin/env python3
"""Compare FlareDB's ClickBench results with plain DataFusion over the same Parquet files (FLA-218).

For each chosen query the script runs it over HTTP against FlareDB and through `datafusion-cli`
(no FlareDB code, no indexes) over the unmodified ClickBench Parquet directory, normalises both
results and reports MATCH or MISMATCH with the first differing row. A query that errors on one
side or both is reported as such; nothing is fixed or worked around.

Usage:
  clickbench_check.py --queries queries.sql --parquet-dir DIR --datafusion-cli BIN \
      [--url http://localhost:28099] [--binary-as-string false] 1 2 3 20 ...

Query numbers are 1-based line numbers of the queries file. `--binary-as-string` is
DataFusion's `datafusion.execution.parquet.binary_as_string`; FlareDB 9111a5a always reads the
text columns as binary, so `false` is the like-for-like setting (DataFusion prints binary as
hex; this script decodes the hex so the text compares equal).
"""
import argparse
import csv
import io
import json
import re
import subprocess
import sys
import urllib.request


def norm_cell(v):
    if v is None:
        return "NULL"
    s = str(v)
    if re.fullmatch(r"-?\d+\.\d+(e[+-]?\d+)?", s, re.I) or re.fullmatch(r"-?\d+e[+-]?\d+", s, re.I):
        return f"{float(s):.9g}"
    return s


def unhex(flare_cell, df_cell):
    """DataFusion prints binary as hex; if decoding it gives FlareDB's text, the cells are equal."""
    if flare_cell != df_cell and re.fullmatch(r"(?:[0-9a-f]{2})+", df_cell):
        try:
            if bytes.fromhex(df_cell).decode() == flare_cell:
                return flare_cell
        except UnicodeDecodeError:
            pass
    return df_cell


def flare(url, sql):
    req = urllib.request.Request(
        url + "/query/sql", data=json.dumps({"sql": sql}).encode(), headers={"Content-Type": "application/json"}
    )
    try:
        body = json.load(urllib.request.urlopen(req, timeout=900))
    except urllib.error.HTTPError as e:
        return None, f"HTTP {e.code}: {e.read()[:300].decode(errors='replace')}"
    return [[norm_cell(c) for c in row] for row in body["result_table"]["rows"]], None


def datafusion(cli, parquet_dir, sql, binary_as_string):
    script = (
        f"SET datafusion.execution.parquet.binary_as_string = {binary_as_string};\n"
        f"CREATE EXTERNAL TABLE hits STORED AS PARQUET LOCATION '{parquet_dir}/';\n{sql}\n"
    )
    out = subprocess.run([cli, "--format", "csv", "-q", "-c", script], capture_output=True, text=True)
    if out.returncode != 0 or out.stdout.startswith("Error") or "Error" in out.stderr[:200]:
        return None, (out.stdout + out.stderr)[:300]
    rows = list(csv.reader(io.StringIO(out.stdout)))
    return [[norm_cell(c) for c in r] for r in rows[1:]], None


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--queries", required=True)
    ap.add_argument("--parquet-dir", required=True)
    ap.add_argument("--datafusion-cli", required=True)
    ap.add_argument("--url", default="http://localhost:28099")
    ap.add_argument("--binary-as-string", default="false")
    ap.add_argument("numbers", nargs="+", type=int)
    a = ap.parse_args()
    lines = [l.strip() for l in open(a.queries) if l.strip()]
    for n in a.numbers:
        sql = lines[n - 1]
        f_rows, f_err = flare(a.url, sql)
        d_rows, d_err = datafusion(a.datafusion_cli, a.parquet_dir, sql, a.binary_as_string)
        if f_err or d_err:
            print(f"Q{n:02d} NOT-COMPARED flaredb={'ok' if not f_err else f_err!r} datafusion={'ok' if not d_err else d_err!r}")
            continue
        d_rows = [[unhex(f, d) for f, d in zip(fr, dr)] + dr[len(fr):] for fr, dr in zip(f_rows, d_rows)] + d_rows[len(f_rows):]
        if f_rows == d_rows:
            print(f"Q{n:02d} MATCH rows={len(f_rows)}")
        else:
            same_set = sorted(f_rows) == sorted(d_rows)
            i = next((i for i, (x, y) in enumerate(zip(f_rows, d_rows)) if x != y), min(len(f_rows), len(d_rows)))
            print(
                f"Q{n:02d} MISMATCH{' (same rows, different order)' if same_set else ''} "
                f"flaredb_rows={len(f_rows)} datafusion_rows={len(d_rows)} first_diff_row={i} "
                f"flaredb={f_rows[i:i+1]} datafusion={d_rows[i:i+1]}"
            )
        sys.stdout.flush()


if __name__ == "__main__":
    main()
