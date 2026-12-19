# -*- coding: utf-8 -*-
"""Filter Receita Federal CNPJ open data to freight-forwarding / logistics companies.

Outputs:
  processed/br_cnpj_leads.csv  (pipeline-compatible generic format)
  processed/br_cnpj_estoque.csv (all active establishments in selected CNAEs, joined)
  processed/summary.json
"""
import argparse
import csv
import io
import json
import os
import sys
import time
import zipfile
from collections import Counter, defaultdict

CNAE_INFO = {
    # code: (tier, entity_type_zh, label)
    "5250802": ("core", "报关行", "Atividades de despachantes aduaneiros"),
    "5250803": ("core", "货代", "Agenciamento de cargas, exceto para o transporte marítimo"),
    "5250804": ("core", "物流/货代", "Organização logística do transporte de carga"),
    "5250805": ("core", "多式联运经营人", "Operador de transporte multimodal - OTM"),
    "5232000": ("adjacent", "船代", "Atividades de agenciamento marítimo"),
    "5239700": ("adjacent", "水运辅助", "Atividades auxiliares dos transportes aquaviários"),
    "5239799": ("adjacent", "水运辅助", "Atividades auxiliares dos transportes aquaviários"),
    "5240199": ("adjacent", "空运辅助", "Atividades auxiliares dos transportes aéreos"),
    "5211799": ("adjacent", "仓储", "Depósitos de mercadorias para terceiros"),
    "5212500": ("adjacent", "装卸", "Carga e descarga"),
    "5250801": ("adjacent", "船舶供应/报关代理", "Comissaria de despachos"),
    "4930201": ("extended", "公路货运", "Transporte rodoviário de carga (municipal)"),
    "4930202": ("extended", "公路货运", "Transporte rodoviário de carga (intermunicipal/interestadual/internacional)"),
    "4930203": ("extended", "公路货运", "Transporte rodoviário de produtos perigosos"),
    "5011401": ("extended", "海运承运人", "Transporte marítimo de cabotagem - Carga"),
    "5012201": ("extended", "海运承运人", "Transporte marítimo de longo curso - Carga"),
    "5120000": ("extended", "航空货运", "Transporte aéreo de carga"),
    "5320202": ("extended", "快递", "Serviços de entrega rápida"),
    "5229099": ("extended", "其他运输辅助", "Outras atividades auxiliares dos transportes terrestres"),
    "7490104": ("extended", "商务中介", "Atividades de intermediação e agenciamento de serviços e negócios em geral"),
}
CORE = {k for k, v in CNAE_INFO.items() if v[0] == "core"}
ADJACENT = {k for k, v in CNAE_INFO.items() if v[0] == "adjacent"}
EXTENDED = {k for k, v in CNAE_INFO.items() if v[0] == "extended"}


def log(msg):
    print(time.strftime("[%H:%M:%S] ") + str(msg), flush=True)


def open_zip_csv(path):
    z = zipfile.ZipFile(path)
    names = [n for n in z.namelist() if n.lower().endswith(".csv") or "." in n]
    name = names[0]
    fh = z.open(name)
    text = io.TextIOWrapper(fh, encoding="latin1", newline="")
    return z, text, name


def read_lookup(zip_path, out_csv=None):
    z, text, name = open_zip_csv(zip_path)
    rd = csv.reader(text, delimiter=";")
    rows = []
    for r in rd:
        if len(r) < 2:
            continue
        rows.append([x.strip() for x in r])
    z.close()
    if out_csv:
        with open(out_csv, "w", encoding="utf-8-sig", newline="") as f:
            w = csv.writer(f)
            w.writerow(["codigo", "descricao"])
            w.writerows(rows)
    return rows


def load_municipios(zip_path):
    m = {}
    z, text, _ = open_zip_csv(zip_path)
    for r in csv.reader(text, delimiter=";"):
        if len(r) >= 2:
            m[r[0].strip()] = r[1].strip()
    z.close()
    return m


def load_qualificacoes(zip_path):
    m = {}
    z, text, _ = open_zip_csv(zip_path)
    for r in csv.reader(text, delimiter=";"):
        if len(r) >= 2:
            m[r[0].strip()] = r[1].strip()
    z.close()
    return m


def load_cnaes(zip_path):
    m = {}
    z, text, _ = open_zip_csv(zip_path)
    for r in csv.reader(text, delimiter=";"):
        if len(r) >= 2:
            m[r[0].strip()] = r[1].strip()
    z.close()
    return m


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--month", default="2026-12")
    ap.add_argument("--base-dir", default=r"C:\Users\lmffc\.dsh\bot\workspace\data\cnpj")
    ap.add_argument("--include-extended", action="store_true")
    ap.add_argument("--no-extended", action="store_true", help="only core + adjacent")
    args = ap.parse_args()

    month_dir = os.path.join(args.base_dir, args.month)
    out_dir = os.path.join(month_dir, "processed")
    os.makedirs(out_dir, exist_ok=True)
    selected = set(CORE) | set(ADJACENT)
    if not args.no_extended:
        selected |= set(EXTENDED)

    cnaes = load_cnaes(os.path.join(month_dir, "Cnaes.zip"))
    municipios = load_municipios(os.path.join(month_dir, "Municipios.zip"))
    quals = load_qualificacoes(os.path.join(month_dir, "Qualificacoes.zip"))
    log(f"loaded {len(cnaes)} CNAEs, {len(municipios)} municipios, {len(quals)} qualificacoes")
    for code in sorted(selected):
        log(f"  selected CNAE {code} [{CNAE_INFO.get(code, ('?',))[0]}] {cnaes.get(code, '?')}")

    # ---------- pass 1: establishments ----------
    est_rows = []
    stats = Counter()
    total_rows = 0
    for i in range(10):
        path = os.path.join(month_dir, f"Estabelecimentos{i}.zip")
        if not os.path.exists(path):
            log(f"MISSING {path}")
            continue
        t = time.time()
        z, text, name = open_zip_csv(path)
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
            if r[5].strip() != "02":  # only active
                continue
            cnae = r[11].strip()
            if cnae not in selected:
                continue
            file_kept += 1
            stats[cnae] += 1
            est_rows.append({
                "basico": r[0].strip(), "ordem": r[1].strip(), "dv": r[2].strip(),
                "matriz_filial": r[3].strip(), "nome_fantasia": r[4].strip(),
                "data_inicio": r[10].strip(), "cnae": cnae,
                "cnae_sec": r[12].strip(), "tipo_logradouro": r[13].strip(),
                "logradouro": r[14].strip(), "numero": r[15].strip(), "complemento": r[16].strip(),
                "bairro": r[17].strip(), "cep": r[18].strip(), "uf": r[19].strip(),
                "municipio_code": r[20].strip(), "ddd1": r[21].strip(), "telefone1": r[22].strip(),
                "ddd2": r[23].strip(), "telefone2": r[24].strip(), "email": r[27].strip().lower(),
            })
        total_rows += file_total
        log(f"Estabelecimentos{i}.zip: rows={file_total} kept={file_kept} ({time.time()-t:.1f}s)")
        z.close()
    log(f"EST TOTAL rows={total_rows} kept={len(est_rows)}")

    needed = {e["basico"] for e in est_rows}
    log(f"needed cnpj_basico: {len(needed)}")

    # ---------- pass 2: companies ----------
    empresas = {}
    for i in range(10):
        path = os.path.join(month_dir, f"Empresas{i}.zip")
        if not os.path.exists(path):
            log(f"MISSING {path}")
            continue
        t = time.time()
        z, text, name = open_zip_csv(path)
        rd = csv.reader(text, delimiter=";")
        kept = 0
        for r in rd:
            if not r:
                continue
            if r[0].strip().lower() == "cnpj_basico":
                continue
            b = r[0].strip()
            if b in needed:
                empresas[b] = {
                    "razao_social": r[1].strip() if len(r) > 1 else "",
                    "natureza": r[2].strip() if len(r) > 2 else "",
                    "qualif_resp": r[3].strip() if len(r) > 3 else "",
                    "capital_social": r[4].strip() if len(r) > 4 else "",
                    "porte": r[5].strip() if len(r) > 5 else "",
                }
                kept += 1
        log(f"Empresas{i}.zip: kept={kept} ({time.time()-t:.1f}s)")
        z.close()
    log(f"EMPRESAS matched={len(empresas)}")

    # ---------- pass 3: partners ----------
    socios = defaultdict(list)
    for i in range(10):
        path = os.path.join(month_dir, f"Socios{i}.zip")
        if not os.path.exists(path):
            log(f"MISSING {path}")
            continue
        t = time.time()
        z, text, name = open_zip_csv(path)
        rd = csv.reader(text, delimiter=";")
        kept = 0
        for r in rd:
            if not r:
                continue
            if r[0].strip().lower() == "cnpj_basico":
                continue
            b = r[0].strip()
            if b in needed and len(r) > 5:
                socios[b].append({
                    "tipo": (r[1].strip() if len(r) > 1 else ""),
                    "nome": r[2].strip() if len(r) > 2 else "",
                    "qualif": r[4].strip() if len(r) > 4 else "",
                    "entrada": r[5].strip() if len(r) > 5 else "",
                    "faixa_etaria": r[10].strip() if len(r) > 10 else "",
                })
                kept += 1
        log(f"Socios{i}.zip: kept={kept} ({time.time()-t:.1f}s)")
        z.close()
    log(f"SOCIOS matched_basicos={len(socios)}")

    # ---------- build final rows ----------
    def pick_owner(slist):
        if not slist:
            return "", ""
        def score(s):
            q = (quals.get(s["qualif"], "") + " " + s["qualif"]).lower()
            if "administrador" in q or "sócio-administrador" in q or "socio-administrador" in q:
                return 3
            if "sócio" in q or "socio" in q:
                return 2
            if "presidente" in q or "diretor" in q:
                return 2
            return 1
        best = sorted(slist, key=score, reverse=True)[0]
        return best["nome"], quals.get(best["qualif"], best["qualif"])

    def title(slist):
        return "; ".join(f"{s['nome']} ({quals.get(s['qualif'], s['qualif'])})" for s in slist[:5])

    def fmt_phone(ddd, tel):
        d = "".join(ch for ch in (ddd + tel) if ch.isdigit())
        return ("+55" + d) if d else ""

    out_rows = []
    for e in est_rows:
        b = e["basico"]
        emp = empresas.get(b, {})
        slist = socios.get(b, [])
        nome = emp.get("razao_social") or e["nome_fantasia"]
        fantasia = e["nome_fantasia"]
        city = municipios.get(e["municipio_code"], e["municipio_code"])
        addr = " ".join(x for x in [e["tipo_logradouro"], e["logradouro"], e["numero"], e["complemento"]] if x)
        addr = ", ".join(x for x in [addr, e["bairro"], e["cep"], city, e["uf"]] if x)
        cnpj = f"{b}{e['ordem']}{e['dv']}"
        cnpj_fmt = f"{cnpj[:2]}.{cnpj[2:5]}.{cnpj[5:8]}/{cnpj[8:12]}-{cnpj[12:]}"
        tier, etype, clabel = CNAE_INFO.get(e["cnae"], ("extended", "物流", cnaes.get(e["cnae"], "")))
        owner_name, owner_title = pick_owner(slist)
        phone = fmt_phone(e["ddd1"], e["telefone1"]) or fmt_phone(e["ddd2"], e["telefone2"])
        porte = {"01": "MEI", "02": "Micro", "03": "Pequeno", "05": "Médio", "04": "Médio", "00": "Não informado"}.get(emp.get("porte", ""), emp.get("porte", ""))
        extras = []
        if porte:
            extras.append(f"Porte(porte_empresa)={porte}")
        if fantasia and fantasia != nome:
            extras.append(f"Nome fantasia={fantasia}")
        if len(slist) > 0:
            extras.append(f"Sócios: {title(slist)}")
        if e["cnae_sec"]:
            extras.append(f"CNAE secundário={e['cnae_sec']}")
        extras.append(f"CNAE tier={tier}; {clabel}")
        rec = {
            "registration_no": cnpj_fmt,
            "company_name_local": nome,
            "country": "BR",
            "city": city,
            "address": addr,
            "services": f"{clabel}" + (f"; {cnaes.get(e['cnae'], '')}" if cnaes.get(e['cnae']) and False else ""),
            "entity_type": etype,
            "contact_name": owner_name,
            "contact_title": owner_title,
            "company_email": e["email"],
            "company_phone": phone,
            "employee_count": "",
            "website": "",
            "source_urls": f"https://arquivos.receitafederal.gov.br/ (CNPJ 开放数据 {args.month})",
            "confidence": "B",
            "email_status": "unverified",
            "phone_status": "unverified",
            "verification_method": f"Receita Federal CNPJ 开放数据 {args.month}；未做SMTP/号码验证",
            "verified_at": time.strftime("%Y-%m-%d"),
            "notes": "; ".join(extras),
            "outreach_status": "未联系",
        }
        rec["_tier"] = tier
        rec["_cnae"] = e["cnae"]
        out_rows.append(rec)

    out_rows.sort(key=lambda r: ({"core": 0, "adjacent": 1, "extended": 2}[r["_tier"]], r["company_name_local"]))
    lead_path = os.path.join(out_dir, "br_cnpj_leads.csv")
    keys = [k for k in out_rows[0].keys()] if out_rows else []
    with open(lead_path, "w", encoding="utf-8-sig", newline="") as f:
        w = csv.DictWriter(f, fieldnames=keys, extrasaction="ignore")
        w.writeheader()
        w.writerows(out_rows)

    summary = {
        "month": args.month,
        "estabelecimentos_scanned": total_rows,
        "active_selected": len(out_rows),
        "matched_empresas": len(empresas),
        "matched_socios_basicos": len(socios),
        "by_cnae": {k: v for k, v in stats.most_common()},
        "by_tier": dict(Counter(r["_tier"] for r in out_rows)),
        "with_email": sum(1 for r in out_rows if r["company_email"]),
        "with_phone": sum(1 for r in out_rows if r["company_phone"]),
        "with_owner": sum(1 for r in out_rows if r["contact_name"]),
        "leads_csv": lead_path,
    }
    with open(os.path.join(out_dir, "summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary, f, ensure_ascii=False, indent=2)
    log("SUMMARY " + json.dumps(summary, ensure_ascii=False)[:1000])
    log("DONE " + lead_path)


if __name__ == "__main__":
    main()
