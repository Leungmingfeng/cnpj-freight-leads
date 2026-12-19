# -*- coding: utf-8 -*-
"""Scan Receita Federal 'Estabelecimentos' ZIPs and extract public registry
email + phone + mobile for active establishments in core/adjacent freight CNAEs.

Outputs:
  <base-dir>/<month>/emails/br_cnpj_contacts.csv
  <base-dir>/<month>/emails/summary.json

The Estabelecimentos layout (30 columns, 2025+):
 0 cnpj_basico, 1 cnpj_ordem, 2 cnpj_dv, 3 matriz_filial, 4 nome_fantasia,
 5 situacao_cadastral, 6 data_situacao, 7 motivo_situacao, 8 cidade_exterior,
 9 codigo_pais, 10 data_inicio_atividade, 11 cnae_principal, 12 cnaes_secundarios,
 13 tipo_logradouro, 14 logradouro, 15 numero, 16 complemento, 17 bairro,
 18 cep, 19 uf, 20 codigo_municipio, 21 ddd1, 22 telefone1, 23 ddd2,
 24 telefone2, 25 ddd_fax, 26 fax, 27 correio_eletronico, 28 situacao_especial,
 29 data_situacao_especial
"""
import argparse, csv, io, json, os, time, zipfile
from collections import Counter

CORE = {"5250802", "5250803", "5250804", "5250805"}
ADJACENT = {"5232000", "5239700", "5239799", "5240199", "5211799", "5212500", "5250801"}
SELECTED = CORE | ADJACENT


def log(msg):
    print(time.strftime("[%H:%M:%S] ") + str(msg), flush=True)


def digits(s):
    return "".join(ch for ch in (s or "") if ch.isdigit())


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", default="2026-12")
    ap.add_argument("--base-dir", default="data/cnpj")
    args = ap.parse_args()
    month_dir = os.path.join(args.base_dir, args.month)
    out_dir = os.path.join(month_dir, "emails")
    os.makedirs(out_dir, exist_ok=True)
    out_path = os.path.join(out_dir, "br_cnpj_contacts.csv")
    cols = ["cnpj", "cnae_principal", "email", "ddd1", "telefone1", "ddd2", "telefone2",
            "ddd_fax", "fax", "matriz_filial", "nome_fantasia", "data_inicio_atividade"]
    stats = Counter()
    total_rows = 0
    kept = 0
    t0 = time.time()
    with open(out_path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=cols)
        w.writeheader()
        for i in range(10):
            path = os.path.join(month_dir, f"Estabelecimentos{i}.zip")
            if not os.path.exists(path):
                log(f"MISSING {path}")
                continue
            t = time.time()
            z = zipfile.ZipFile(path)
            names = [n for n in z.namelist() if n.lower().endswith(".csv") or "." in n]
            zf = z.open(names[0])
            text = io.TextIOWrapper(zf, encoding="cp1252", errors="replace", newline="")
            rd = csv.reader(text, delimiter=";")
            file_total = file_kept = 0
            for r in rd:
                if not r:
                    continue
                file_total += 1
                if r[0].strip().lower() == "cnpj_basico":
                    continue
                if len(r) < 28:
                    continue
                if r[5].strip() != "02":
                    continue
                cnae = r[11].strip()
                if cnae not in SELECTED:
                    continue
                file_kept += 1
                cnpj = digits(r[0]) + digits(r[1]) + digits(r[2])
                w.writerow({
                    "cnpj": cnpj,
                    "cnae_principal": cnae,
                    "email": r[27].strip().lower(),
                    "ddd1": r[21].strip(), "telefone1": r[22].strip(),
                    "ddd2": r[23].strip(), "telefone2": r[24].strip(),
                    "ddd_fax": r[25].strip(), "fax": r[26].strip(),
                    "matriz_filial": r[3].strip(), "nome_fantasia": r[4].strip(),
                    "data_inicio_atividade": r[10].strip(),
                })
                stats[cnae] += 1
            total_rows += file_total
            kept += file_kept
            log(f"Estabelecimentos{i}.zip rows={file_total} kept={file_kept} ({time.time()-t:.1f}s)")
            z.close()
    summary = {
        "month": args.month,
        "estabelecimentos_rows_scanned": total_rows,
        "active_selected_rows": kept,
        "by_cnae": dict(stats.most_common()),
        "selected_cnaes": sorted(SELECTED),
        "elapsed_seconds": round(time.time() - t0, 1),
        "output_csv": out_path,
    }
    with open(os.path.join(out_dir, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    log("SUMMARY " + json.dumps(summary, ensure_ascii=False)[:1200])


if __name__ == "__main__":
    main()
