# -*- coding: utf-8 -*-
"""Process official INEGI DENUE state CSV ZIPs (extracted CSV files) into:
  data/mx_denue/mx_denue_full.parquet      (all establishments)
  data/mx_denue/mx_denue_logistics.parquet (freight/logistics related subset)
  data/mx_denue/mx_denue_summary.json

The official 2026 state CSV columns include:
ID, CLEE, NOM_ESTAB, RAZ_SOCIAL, CODIGO_ACT, NOMBRE_ACT, PER_OCU,
TIPO_VIAL, NOM_VIAL, NUMERO_EXT, NUMERO_INT, NOMB_ASENT, COD_POSTAL,
ENTIDAD, MUNICIPIO, LOCALIDAD, TELEFONO, CORREOELEC, WWW, TIPOUNIECO,
LATITUD, LONGITUD, FECHA_ALTA
"""
import argparse, csv, glob, json, os, re, sys, time, unicodedata
from collections import Counter


def nz(s):
    s = unicodedata.normalize("NFKD", str(s or ""))
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


def read_csv_rows(path):
    with open(path, "rb") as f:
        raw = f.read(200000)
    text = None
    enc = "latin1"
    for e in ("utf-8-sig", "latin1", "cp1252"):
        try:
            text = raw.decode(e); enc = e; break
        except Exception:
            pass
    first = text.splitlines()[0] if text else ""
    delim = max(["|", ",", ";", "\t"], key=lambda d: first.count(d))
    with open(path, "r", encoding=enc, errors="replace", newline="") as f:
        rd = csv.reader(f, delimiter=delim)
        header = next(rd)
        for row in rd:
            yield header, row


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--csv-dir", default="data/denue_csv")
    ap.add_argument("--out-dir", default="data/mx_denue")
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    all_files = sorted(glob.glob(os.path.join(args.csv_dir, "**", "*.csv"), recursive=True))
    files = [f for f in all_files if "diccionario" not in os.path.basename(f).lower()]
    data_like = [f for f in files if "denue_inegi" in os.path.basename(f).lower()]
    if data_like:
        files = data_like
    print("DATA CSV files", len(files), flush=True)
    if not files:
        raise SystemExit("no data csv files")

    norm_path = os.path.join(args.out_dir, "_normalized.csv")
    out_cols = ["denue_id", "legal_name", "trade_name", "industry_code", "industry_desc", "employee_range",
                "address_full", "municipality", "state_region", "neighborhood", "postal_code", "street",
                "phone_main", "company_email", "website", "latitude", "longitude"]
    per_file = []
    total = 0
    error_samples = []
    t0 = time.time()
    with open(norm_path, "w", encoding="utf-8", newline="") as fo:
        w = csv.writer(fo)
        w.writerow(out_cols)
        for path in files:
            t1 = time.time()
            n = 0
            try:
                for header, row in read_csv_rows(path):
                    if len(row) < 5:
                        continue
                    cols = {nz(h): v for h, v in zip(header, row)}
                    def g(*names):
                        for nm in names:
                            if nm in cols:
                                v = (cols.get(nm) or "").strip()
                                if v:
                                    return v
                        return ""
                    # skip repeated header rows inside data
                    if g("id", "clee") in ("ID", "CLEE"):
                        continue
                    street = " ".join(x for x in [g("tipo_vial"), g("nom_vial"), g("numero_ext"), g("numero_int")] if x)
                    addr = ", ".join(x for x in [street, g("nomb_asent", "nom_asent", "colonia"), g("cod_postal", "cp"), g("municipio"), g("entidad", "estado")] if x)
                    legal = g("raz_social", "razon_social") or g("nom_estab")
                    trade = g("nom_estab")
                    emp = g("per_ocu", "personal_ocupado")
                    ind = g("nombre_act", "actividad")
                    code = g("codigo_act", "codigo_actividad")
                    w.writerow([
                        g("id", "clee"), legal, trade, code, ind, emp, addr,
                        g("municipio"), g("entidad", "estado"), g("nomb_asent", "nom_asent", "colonia"),
                        g("cod_postal", "cp"), street,
                        g("telefono"), g("correoelec", "correo_electronico", "correo_e", "email").lower(),
                        g("www", "sitio_inet", "sitio_web", "website"),
                        g("latitud"), g("longitud"),
                    ])
                    n += 1
            except Exception as e:
                error_samples.append((os.path.basename(path), type(e).__name__, str(e)[:200]))
            per_file.append((os.path.basename(path), n))
            total += n
            print(f"FILE {os.path.basename(path)} rows={n} sec={round(time.time()-t1,1)}", flush=True)
    print("NORMALIZED rows", total, "sec", round(time.time() - t0, 1), "errors", error_samples[:5], flush=True)

    sys.path.insert(0, os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "lead-data", "py-libs"))
    import duckdb
    con = duckdb.connect()
    con.execute("SET threads=4"); con.execute("SET enable_progress_bar=false")
    np = norm_path.replace("\\", "/")
    con.execute(f"CREATE VIEW raw AS SELECT * FROM read_csv('{np}', header=true, delim=',', quote='\"', escape='\"', all_varchar=true, strict_mode=false, null_padding=true, ignore_errors=true, parallel=false, max_line_size=10000000)")
    full = os.path.join(args.out_dir, "mx_denue_full.parquet").replace("\\", "/")
    con.execute(f"COPY (SELECT * FROM raw) TO '{full}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    print("wrote full", full, os.path.getsize(full), flush=True)
    con.execute(f"CREATE VIEW fullv AS SELECT * FROM read_parquet('{full}')")
    logistics_regex = r"transporte de carga|transporte de mercanc|mensajer|paqueter|almacenamiento|bodega|agente[s]? aduanal|agencia[s]? aduanal|log[ií]stica|operador log[ií]stico|servicios de carga|consolidaci[oó]n de carga|agencia[s]? de transporte|transporte mar[ií]timo|transporte a[eé]reo|transporte ferroviario|transporte por ferrocarril|autotransporte de carga|courier|mudanza|flete|navier|servicios de apoyo al transporte|transporte de contenedores|carga y descarga|estiba|agente aduanal|agencia aduanal|transporte de pasajeros"
    exclude_regex = r"pasajeros|tur[ií]stic|viajes|taxi|autobuses|transporte escolar|transporte de pasajeros"
    logi = os.path.join(args.out_dir, "mx_denue_logistics.parquet").replace("\\", "/")
    con.execute(f"""COPY (
      SELECT * FROM fullv
      WHERE regexp_matches(coalesce(industry_desc,''), '{logistics_regex}', 'i')
        AND NOT regexp_matches(coalesce(industry_desc,''), '{exclude_regex}', 'i')
    ) TO '{logi}' (FORMAT PARQUET, COMPRESSION ZSTD)""")
    print("wrote logistics", logi, os.path.getsize(logi), flush=True)

    def one(q):
        return con.execute(q).fetchone()
    summary = {
        "total_rows": one("SELECT count(*) FROM fullv")[0],
        "with_name": one("SELECT count(*) FROM fullv WHERE coalesce(trim(legal_name),'')<>''")[0],
        "with_phone": one("SELECT count(*) FROM fullv WHERE coalesce(trim(phone_main),'')<>''")[0],
        "with_email": one("SELECT count(*) FROM fullv WHERE coalesce(trim(company_email),'')<>''")[0],
        "with_website": one("SELECT count(*) FROM fullv WHERE coalesce(trim(website),'')<>''")[0],
        "with_employee_range": one("SELECT count(*) FROM fullv WHERE coalesce(trim(employee_range),'')<>''")[0],
        "logistics_rows": one(f"SELECT count(*) FROM read_parquet('{logi}')")[0],
        "logistics_with_phone": one(f"SELECT count(*) FROM read_parquet('{logi}') WHERE coalesce(trim(phone_main),'')<>''")[0],
        "logistics_with_email": one(f"SELECT count(*) FROM read_parquet('{logi}') WHERE coalesce(trim(company_email),'')<>''")[0],
        "logistics_with_website": one(f"SELECT count(*) FROM read_parquet('{logi}') WHERE coalesce(trim(website),'')<>''")[0],
        "top_logistics_activities": con.execute(f"SELECT industry_code, industry_desc, count(*) n FROM read_parquet('{logi}') GROUP BY 1,2 ORDER BY n DESC LIMIT 40").fetchall(),
        "top_activities": con.execute("SELECT industry_code, industry_desc, count(*) n FROM fullv GROUP BY 1,2 ORDER BY n DESC LIMIT 20").fetchall(),
        "per_file_rows": per_file, "errors": error_samples,
        "source": "INEGI DENUE official bulk CSV (2026 edition)",
        "download_url_pattern": "https://www.inegi.org.mx/contenidos/masiva/denue/denue_XX_csv.zip",
    }
    with open(os.path.join(args.out_dir, "mx_denue_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(json.dumps({k: summary[k] for k in ("total_rows", "with_name", "with_phone", "with_email", "with_website", "with_employee_range", "logistics_rows", "logistics_with_phone", "logistics_with_email", "logistics_with_website")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
