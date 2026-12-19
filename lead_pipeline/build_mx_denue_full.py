# -*- coding: utf-8 -*-
"""Process official INEGI DENUE state CSV ZIPs into:
  data/mx_denue/mx_denue_full.parquet      (all establishments)
  data/mx_denue/mx_denue_logistics.parquet (freight/logistics related subset)
  data/mx_denue/mx_denue_summary.json
Official download pattern: https://www.inegi.org.mx/contenidos/masiva/denue/denue_XX_csv.zip
"""
import argparse, csv, glob, io, json, os, re, sys, time, unicodedata, zipfile

WS = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))


def nz(s):
    s = unicodedata.normalize("NFKD", str(s or ""))
    s = "".join(c for c in s if not unicodedata.combining(c)).lower()
    return re.sub(r"[^a-z0-9]+", "_", s).strip("_")


def detect_format(path):
    with open(path, "rb") as f:
        raw = f.read(200000)
    text = None
    enc = None
    for e in ("utf-8-sig", "latin1", "cp1252"):
        try:
            text = raw.decode(e)
            enc = e
            break
        except Exception:
            pass
    first = text.splitlines()[0] if text else ""
    counts = {d: first.count(d) for d in ["|", ",", ";", "\t"]}
    delim = max(counts, key=counts.get)
    return delim, (enc or "utf-8")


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
    print("CSV files", len(files), flush=True)
    if not files:
        raise SystemExit("no csv files found")
    delim, enc = detect_format(files[0])
    with open(files[0], "r", encoding=enc, errors="replace", newline="") as f:
        header = next(csv.reader(f, delimiter=delim))
    print("delimiter", repr(delim), "encoding", enc, "columns", header, flush=True)
    colmap = {nz(c): c for c in header}
    cols = set(colmap)

    def actual(*names):
        for n in names:
            if nz(n) in colmap:
                return colmap[nz(n)]
        return None

    def ref(*names, default="''"):
        a = actual(*names)
        return f'"{a}"' if a else default

    def concat(parts, sep=" "):
        exprs = [p for p in parts if p and p != "''"]
        if not exprs:
            return "''"
        return "trim(concat_ws('" + sep + "', " + ", ".join("nullif(trim(" + e + "),'')" for e in exprs) + "))"

    street = concat([ref("tipo_vial"), ref("nom_vial", "vialidad", "nom_via")])
    addr = concat([street, ref("numero_ext"), ref("numero_int"), ref("nom_asent", "colonia", "asentamiento"), ref("cp")], ", ")
    addr_full = concat([addr, ref("municipio", "nom_municipio"), ref("entidad", "estado", "nom_ent")], ", ")
    name_expr = f"coalesce(nullif(trim({ref('raz_social', 'razon_social')}),''), nullif(trim({ref('nom_estab', 'nombre_establecimiento', 'nombre')}),''))"
    trade_expr = ref("nom_estab", "nombre_establecimiento", "nombre")
    activity_expr = ref("nombre_act", "nombre_actividad", "actividad")
    code_expr = ref("codigo_act", "codigo_actividad", "cve_actividad")
    phone_expr = ref("telefono")
    email_expr = lower = f"lower(trim({ref('correo_e', 'correo_electronico', 'email')}))"
    web_expr = ref("sitio_inet", "sitio_web", "website")
    emp_expr = ref("per_ocu", "personal_ocupado", "estrato")
    id_expr = ref("id", "ide", "clee")
    lat_expr = ref("latitud", "lat")
    lon_expr = ref("longitud", "lon", "lng")
    ent_expr = ref("entidad", "estado", "nom_ent")
    mun_expr = ref("municipio", "nom_municipio")
    loc_expr = ref("localidad", "nom_loc")
    cp_expr = ref("cp", "codigo_postal")
    colonia_expr = ref("nom_asent", "colonia", "asentamiento")

    import duckdb
    con = duckdb.connect()
    con.execute("SET threads=4")
    con.execute("SET enable_progress_bar=false")
    file_list = "[" + ",".join("'" + f.replace("'", "''") + "'" for f in files) + "]"
    read_opts = f"read_csv({file_list}, delim='{delim}', header=true, quote='\"', escape='\"', all_varchar=true, union_by_name=true, ignore_errors=true, strict_mode=false, null_padding=true, filename=false)"
    con.execute(f"CREATE VIEW raw AS SELECT * FROM {read_opts}")
    print("raw rows", con.execute("SELECT count(*) FROM raw").fetchone()[0], flush=True)
    select_sql = f"""
      SELECT
        {id_expr} AS denue_id,
        {name_expr} AS legal_name,
        {trade_expr} AS trade_name,
        {code_expr} AS industry_code,
        {activity_expr} AS industry_desc,
        {emp_expr} AS employee_range,
        {addr_full} AS address_full,
        {mun_expr} AS municipality,
        {ent_expr} AS state_region,
        {colonia_expr} AS neighborhood,
        {cp_expr} AS postal_code,
        {phone_expr} AS phone_main,
        {email_expr} AS company_email,
        {web_expr} AS website,
        {lat_expr} AS latitude,
        {lon_expr} AS longitude
      FROM raw
    """
    full = os.path.join(args.out_dir, "mx_denue_full.parquet").replace("\\", "/")
    t = time.time()
    con.execute(f"COPY (SELECT * FROM ({select_sql})) TO '{full}' (FORMAT PARQUET, COMPRESSION ZSTD)")
    print("wrote full", full, os.path.getsize(full), "sec", round(time.time() - t, 1), flush=True)
    con.execute(f"CREATE VIEW fullv AS SELECT * FROM read_parquet('{full}')")

    logistics_regex = r"transporte de carga|transporte de mercanc|mensajer|paqueter|almacenamiento|bodega|agente[s]? aduanal|agencia[s]? aduanal|log[ií]stica|operador log[ií]stico|servicios de carga|consolidaci[oó]n de carga|agencia[s]? de transporte|transporte mar[ií]timo|transporte a[eé]reo|transporte ferroviario|transporte por ferrocarril|autotransporte de carga|courier|mudanza|flete|navier|servicios de apoyo al transporte|transporte de contenedores|carga y descarga|estiba"
    exclude_regex = r"pasajeros|tur[ií]stic|viajes|taxi|autobuses|transporte escolar"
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
        "top_logistics_activities": con.execute(f"SELECT industry_code, industry_desc, count(*) n FROM read_parquet('{logi}') GROUP BY 1,2 ORDER BY n DESC LIMIT 30").fetchall(),
        "top_activities": con.execute("SELECT industry_code, industry_desc, count(*) n FROM fullv GROUP BY 1,2 ORDER BY n DESC LIMIT 20").fetchall(),
        "header": header, "delimiter": delim, "encoding": enc,
        "download_url_pattern": "https://www.inegi.org.mx/contenidos/masiva/denue/denue_XX_csv.zip",
        "source": "INEGI DENUE official bulk CSV (2026 edition)",
        "files": files,
    }
    with open(os.path.join(args.out_dir, "mx_denue_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    print(json.dumps({k: summary[k] for k in ("total_rows", "with_phone", "with_email", "with_website", "with_employee_range", "logistics_rows", "logistics_with_phone", "logistics_with_email")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
