# -*- coding: utf-8 -*-
"""Build the full Brazilian cargo/logistics establishment dataset from the official
CNPJ Parquet mirror (cnpjaberto HF): names from Empresas, contacts/address/CNAE from
Estabelecimentos. Output is B-kou-jing style: every row has official registry fields.
"""
import argparse, json, os, sys, time

CODES = {
    # code: (tier, entity_type_zh, label)
    "5250802": ("core", "报关行", "Atividades de despachantes aduaneiros"),
    "5250803": ("core", "货代", "Agenciamento de cargas, exceto para o transporte marítimo"),
    "5250804": ("core", "物流/货代", "Organização logística do transporte de carga"),
    "5250805": ("core", "多式联运经营人", "Operador de transporte multimodal - OTM"),
    "5232000": ("adjacent", "船代", "Atividades de agenciamento marítimo"),
    "5239701": ("adjacent", "水运辅助", "Atividades auxiliares dos transportes aquaviários"),
    "5239799": ("adjacent", "水运辅助", "Atividades auxiliares dos transportes aquaviários"),
    "5240199": ("adjacent", "空运辅助", "Atividades auxiliares dos transportes aéreos"),
    "5211799": ("adjacent", "仓储", "Depósitos de mercadorias para terceiros"),
    "5212500": ("adjacent", "装卸", "Carga e descarga"),
    "5250801": ("adjacent", "船舶供应/报关代理", "Comissaria de despachos"),
    "5211701": ("adjacent", "仓储", "Armazéns gerais - emissão de warrant"),
    "5211702": ("adjacent", "仓储", "Guarda-móveis"),
    "4930201": ("extended", "公路货运", "Transporte rodoviário de carga municipal"),
    "4930202": ("extended", "公路货运", "Transporte rodoviário de carga intermunicipal/interestadual/internacional"),
    "4930203": ("extended", "公路货运", "Transporte rodoviário de produtos perigosos"),
    "4930204": ("extended", "搬家公司", "Transporte rodoviário de mudanças"),
    "5320201": ("extended", "快递/邮包", "Serviços de malote não realizados pelo Correio Nacional"),
    "5320202": ("extended", "快递", "Serviços de entrega rápida"),
    "5223100": ("extended", "运输场站", "Terminais rodoviários e ferroviários"),
    "5229002": ("extended", "运输辅助", "Atividades auxiliares dos transportes terrestres"),
    "5229099": ("extended", "其他运输辅助", "Outras atividades auxiliares dos transportes terrestres"),
    "5011401": ("extended", "海运承运人", "Transporte marítimo de cabotagem - Carga"),
    "5012201": ("extended", "海运承运人", "Transporte marítimo de longo curso - Carga"),
    "5021101": ("extended", "内河货运", "Transporte por navegação interior de carga municipal"),
    "5021102": ("extended", "内河货运", "Transporte por navegação interior de carga intermunicipal"),
    "5030101": ("extended", "港口/海上支持", "Navegação de apoio marítimo"),
    "5030102": ("extended", "港口/海上支持", "Navegação de apoio portuário"),
    "5099801": ("extended", "水运辅助", "Outras atividades de transporte aquaviário"),
    "5099899": ("extended", "水运辅助", "Outras atividades de transporte aquaviário"),
    "5120000": ("extended", "航空货运", "Transporte aéreo de carga"),
    "5221400": ("extended", "运输辅助", "Serviços de coordenação e controle do transporte de carga"),
    "5222200": ("extended", "运输辅助", "Serviços de capatazia, estiva e movimentação de carga"),
    "5231101": ("extended", "港口管理", "Administração portuária"),
    "5231102": ("extended", "港口管理", "Operação de terminais portuários"),
    "5231103": ("extended", "港口管理", "Operação de instalações portuárias"),
    "5240101": ("extended", "空运辅助", "Operação de aeroportos"),
    "524210": ("extended", "空运辅助", "Atividades auxiliares dos transportes aéreos"),
}
# codes above not present in the 2026 table are simply ignored; add known cargo support codes
CODES.update({
    "5229001": ("extended", "运输辅助", "Serviços de apoio ao transporte terrestre"),
    "5242101": ("extended", "空运辅助", "Operação de aeroportos"),
    "5240199": ("adjacent", "空运辅助", "Atividades auxiliares dos transportes aéreos"),
})


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--base-dir", default="data/cnpj_full")
    ap.add_argument("--out-dir", default="data/br_cargo_full")
    ap.add_argument("--out", default=None)
    args = ap.parse_args()
    os.makedirs(args.out_dir, exist_ok=True)
    out = args.out or os.path.join(args.out_dir, "br_cargo_full.parquet")
    ws = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    sys.path.insert(0, os.path.join(ws, "lead-data", "py-libs"))
    est_dir = os.path.join(args.base_dir, "estabelecimentos")
    emp_dir = os.path.join(args.base_dir, "empresas")
    est_glob = (os.path.join(est_dir, "estabelecimentos*.parquet") if os.path.isdir(est_dir)
                else os.path.join(args.base_dir, "estabelecimentos*.parquet")).replace("\\", "/")
    emp_glob = (os.path.join(emp_dir, "empresas*.parquet") if os.path.isdir(emp_dir)
                else os.path.join(args.base_dir, "empresas*.parquet")).replace("\\", "/")
    has_emp = any(f.endswith(".parquet") for f in os.listdir(emp_dir)) if os.path.isdir(emp_dir) else any(
        f.startswith("empresas") and f.endswith(".parquet") for f in os.listdir(args.base_dir))
    import duckdb
    con = duckdb.connect()
    con.execute("SET threads=4")
    con.execute("SET enable_progress_bar=false")
    con.execute("CREATE TEMP TABLE cnae_map(code VARCHAR, tier VARCHAR, entity_type VARCHAR, label VARCHAR)")
    con.executemany("INSERT INTO cnae_map VALUES (?,?,?,?)", [(k, v[0], v[1], v[2]) for k, v in CODES.items()])
    sel = ",".join("'" + k + "'" for k in CODES)
    select_emp = """
            regexp_replace(e.razao_social, '\\s+\\d{3}\\.?\\d{3}\\.?\\d{3}-?\\d{2}\\s*$', '') AS razao_social,
            e.natureza_juridica AS natureza_juridica,
            e.porte_empresa AS porte_empresa,
            e.capital_social AS capital_social
    """ if has_emp else "'' AS razao_social, '' AS natureza_juridica, '' AS porte_empresa, '' AS capital_social"
    join_emp = """
        LEFT JOIN read_parquet('{emp_glob}') e ON est.cnpj_basico = e.cnpj_basico
    """.format(emp_glob=emp_glob) if has_emp else ""
    q = f"""
    COPY (
      WITH est AS (
        SELECT e.*, e.cnpj_basico || e.cnpj_ordem || e.cnpj_dv AS cnpj14
        FROM read_parquet('{est_glob}') e
        WHERE e.situacao_cadastral = '02' AND e.cnae_fiscal_principal IN ({sel})
      )
      SELECT
        est.cnpj14 AS cnpj,
        {select_emp},
        est.nome_fantasia AS nome_fantasia,
        est.cnae_fiscal_principal AS cnae_principal,
        m.label AS cnae_descricao,
        m.tier AS cnae_tier,
        m.entity_type AS entity_type,
        est.situacao_cadastral AS situacao_cadastral,
        est.data_inicio_atividade AS data_inicio_atividade,
        est.identificador_matriz_filial AS matriz_filial,
        est.uf AS uf,
        est.municipio AS municipio,
        est.tipo_logradouro AS tipo_logradouro,
        est.logradouro AS logradouro,
        est.numero AS numero,
        est.complemento AS complemento,
        est.bairro AS bairro,
        est.cep AS cep,
        est.ddd1 AS ddd1, est.telefone1 AS telefone1,
        est.ddd2 AS ddd2, est.telefone2 AS telefone2,
        est.correio_eletronico AS email
      FROM est
      LEFT JOIN cnae_map m ON est.cnae_fiscal_principal = m.code
      {join_emp}
    ) TO '{out}' (FORMAT PARQUET, COMPRESSION ZSTD)
    """
    t = time.time()
    con.execute(q)
    print("built", out, "elapsed", round(time.time() - t, 1), flush=True)
    summary = con.execute(f"""
      SELECT count(*) AS active_rows,
             count(DISTINCT cnpj) AS unique_cnpj,
             sum(CASE WHEN coalesce(trim(razao_social),'')<>'' THEN 1 ELSE 0 END) AS with_razao,
             sum(CASE WHEN coalesce(trim(nome_fantasia),'')<>'' THEN 1 ELSE 0 END) AS with_fantasia,
             sum(CASE WHEN coalesce(trim(email),'')<>'' THEN 1 ELSE 0 END) AS with_email,
             sum(CASE WHEN coalesce(trim(ddd1||telefone1),'')<>'' OR coalesce(trim(ddd2||telefone2),'')<>'' THEN 1 ELSE 0 END) AS with_phone,
             sum(CASE WHEN coalesce(trim(porte_empresa),'')<>'' THEN 1 ELSE 0 END) AS with_porte
      FROM read_parquet('{out}')
    """).fetchone()
    by_tier = con.execute(f"SELECT cnae_tier, count(*) FROM read_parquet('{out}') GROUP BY 1 ORDER BY 2 DESC").fetchall()
    by_cnae = con.execute(f"SELECT cnae_principal, cnae_descricao, entity_type, count(*) AS n FROM read_parquet('{out}') GROUP BY 1,2,3 ORDER BY n DESC").fetchall()
    summary_obj = {
        "active_rows": summary[0], "unique_cnpj": summary[1], "with_razao": summary[2], "with_fantasia": summary[3],
        "with_email": summary[4], "with_phone": summary[5], "with_porte": summary[6],
        "by_tier": by_tier, "by_cnae": by_cnae, "source": "cnpjaberto HF Parquet mirror (Receita Federal CNPJ 2026-10)",
        "has_empresas": has_emp, "cpf_suffix_stripped": True, "out": out,
    }
    with open(os.path.join(args.out_dir, "br_cargo_full_summary.json"), "w", encoding="utf-8") as f:
        json.dump(summary_obj, f, ensure_ascii=False, indent=2)
    print(json.dumps({k: summary_obj[k] for k in ("active_rows", "unique_cnpj", "with_razao", "with_email", "with_phone", "has_empresas")}, ensure_ascii=False), flush=True)


if __name__ == "__main__":
    main()
