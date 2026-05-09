import asyncio
import aiohttp
import pandas as pd
import psycopg2
from psycopg2.extras import execute_values
from datetime import datetime, timedelta

conection = psycopg2.connect(
    host="localhost", port=5432,
    dbname="db_ceara_transparente_dados",
    user="postgres", password="Ncpacpl@304"
)

API_URL          = "https://api-dados-abertos.cearatransparente.ce.gov.br/transparencia/contratos"
HEADERS          = {"accept": "application/json"}
DATE_INIT        = (datetime.now() - timedelta(days=365)).strftime("%d/%m/%Y")
DATE_END         = datetime.now().strftime("%d/%m/%Y")
MAX_CONCORRENCIA = 10

COLUNAS = [
    "id","isn_sic","isn_parte_destino","isn_parte_origem","isn_modalidade","isn_entidade",
    "cod_concedente","cod_financiador","cod_financiador_including_zeroes",
    "cod_gestora","cod_orgao","cod_secretaria","cod_plano_trabalho",
    "num_spu","num_spu_licitacao","num_contrato","plain_num_contrato","num_certidao",
    "cpf_cnpj_financiador","plain_cpf_cnpj_financiador","descricao_nome_credor",
    "descricao_tipo","descricao_modalidade","descricao_objeto",
    "descricao_justificativa","descricao_situacao","descriaco_edital",
    "tipo_objeto","contract_type","law",
    "descricao_url","descricao_url_pltrb","descricao_url_ddisp","descricao_url_inexg",
    "valor_contrato","valor_can_rstpg",
    "valor_original_concedente","valor_original_contrapartida",
    "valor_atualizado_concedente","valor_atualizado_contrapartida",
    "calculated_valor_aditivo","calculated_valor_ajuste",
    "calculated_valor_empenhado","calculated_valor_pago",
    "data_assinatura","data_inicio","data_termino","data_termino_original",
    "data_rescisao","data_publicacao_portal","data_publicacao_doe",
    "data_processamento","data_auditoria","data_finalizacao_prestacao_contas",
    "created_at","updated_at",
    "flg_tipo","infringement_status","accountability_status",
    "confidential","emergency","has_non_profit_transfer","sequential",
    "gestor_contrato","nome_fiscal",
]

COLUNAS_CONTRATOS_COM_CONVENIOS = [
    "id","num_contrato","descricao_tipo","descricao_modalidade",
    "descricao_objeto","descricao_situacao","descricao_nome_credor",
    "cpf_cnpj_financiador","plain_cpf_cnpj_financiador",
    "valor_contrato","calculated_valor_pago",
    "data_assinatura","data_inicio","data_termino",
    "descricao_situacao_convenio","num_contrato_convenio","valor_convenio",
]

COLUNAS_TIMESTAMPTZ = [
    "data_assinatura","data_inicio","data_termino","data_termino_original",
    "data_rescisao","data_publicacao_portal","data_publicacao_doe",
    "data_processamento","created_at","updated_at",
]
COLUNAS_DATE    = ["data_auditoria","data_finalizacao_prestacao_contas"]
COLUNAS_VALOR   = [c for c in COLUNAS if c.startswith("valor_") or c.startswith("calculated_")]
DATAS_INVALIDAS = {"0001-01-01","0001-01-01T00:00:00.000-02:34","NaT","nan",""}


def extrair_registros(dados):
    if isinstance(dados, list):
        return dados
    if isinstance(dados, dict):
        for chave in ("data","results","items","contratos","convenios"):
            if dados.get(chave):
                return dados[chave]
    return []

def extrair_total_paginas(dados):
    if isinstance(dados, dict):
        for chave in ("total_pages","last_page","totalPages"):
            if dados.get(chave):
                return int(dados[chave])
    return None

async def buscar_pagina(session, semaforo, endpoint, pagina):
    url    = f"{API_URL}/{endpoint}"
    params = {"page": pagina, "data_assinatura_inicio": DATE_INIT, "data_assinatura_fim": DATE_END}
    async with semaforo:
        async with session.get(url, headers=HEADERS, params=params) as resp:
            resp.raise_for_status()
            dados = await resp.json(content_type=None)
    return pagina, extrair_registros(dados)

async def paginar(session, endpoint):
    print(f"\n{60*chr(61)}")
    print(f"  Coletando : {endpoint.upper()}")
    print(f"  Periodo   : {DATE_INIT} -> {DATE_END}")
    print(60*chr(61))
    url    = f"{API_URL}/{endpoint}"
    params = {"page": 1, "data_assinatura_inicio": DATE_INIT, "data_assinatura_fim": DATE_END}
    async with session.get(url, headers=HEADERS, params=params) as resp:
        resp.raise_for_status()
        dados_p1 = await resp.json(content_type=None)
    registros_p1  = extrair_registros(dados_p1)
    total_paginas = extrair_total_paginas(dados_p1)
    if not registros_p1:
        print(f"  [{endpoint}] Nenhum registro encontrado.")
        return []
    print(f"  Pagina 1: {len(registros_p1)} registros | Total paginas: {total_paginas or chr(63)}")
    semaforo = asyncio.Semaphore(MAX_CONCORRENCIA)
    if total_paginas and total_paginas > 1:
        tarefas    = [buscar_pagina(session, semaforo, endpoint, p) for p in range(2, total_paginas + 1)]
        resultados = await asyncio.gather(*tarefas, return_exceptions=True)
    else:
        resultados = []
        pagina     = 2
        while True:
            lote      = [buscar_pagina(session, semaforo, endpoint, p) for p in range(pagina, pagina + MAX_CONCORRENCIA)]
            respostas = await asyncio.gather(*lote, return_exceptions=True)
            algum_dado = False
            for r in respostas:
                if not isinstance(r, Exception) and r[1]:
                    resultados.append(r)
                    algum_dado = True
            if not algum_dado:
                break
            pagina += MAX_CONCORRENCIA
    todos = list(registros_p1)
    for r in resultados:
        if isinstance(r, Exception):
            print(f"  [ERRO] {r}")
        else:
            todos.extend(r[1])
    print(f"  [{endpoint}] Total coletado: {len(todos)} registros")
    return todos

def limpar_valor(v):
    try:
        if pd.isna(v):
            return None
    except (TypeError, ValueError):
        pass
    if str(v).strip() in DATAS_INVALIDAS:
        return None
    return v

def criar_dataframe(registros, nome):
    if not registros:
        print(f"  [{nome}] Nenhum registro.")
        return pd.DataFrame(columns=COLUNAS)
    df = pd.DataFrame(registros)
    for col in COLUNAS:
        if col not in df.columns:
            df[col] = None
    df = df[COLUNAS].copy()
    for col in COLUNAS_VALOR:
        df[col] = (df[col].astype(str)
            .str.replace(".", "", regex=False)
            .str.replace(",", ".", regex=False)
            .pipe(pd.to_numeric, errors="coerce"))
    for col in COLUNAS_TIMESTAMPTZ:
        df[col] = df[col].apply(limpar_valor)
        df[col] = pd.to_datetime(df[col], utc=True, errors="coerce")
    for col in COLUNAS_DATE:
        df[col] = df[col].apply(limpar_valor)
        df[col] = pd.to_datetime(df[col], errors="coerce").dt.date
    df.drop_duplicates(subset=["id"], inplace=True)
    print(f"  [{nome}] DataFrame: {df.shape[0]} linhas x {df.shape[1]} colunas")
    return df

def criar_df_contratos_com_convenios(df_contratos, df_convenios):
    print(f"\n{60*chr(61)}")
    print("  Gerando: CONTRATOS_COM_CONVENIOS")
    print(60*chr(61))
    if df_contratos.empty or df_convenios.empty:
        print("  Dados insuficientes para o join.")
        return pd.DataFrame(columns=COLUNAS_CONTRATOS_COM_CONVENIOS)
    convenios_recentes = (
        df_convenios
        .sort_values("data_assinatura", ascending=False)
        .groupby("plain_cpf_cnpj_financiador", as_index=False)
        .first()
    )[["plain_cpf_cnpj_financiador","descricao_situacao","num_contrato","valor_contrato"]]
    convenios_recentes = convenios_recentes.rename(columns={
        "descricao_situacao": "descricao_situacao_convenio",
        "num_contrato":       "num_contrato_convenio",
        "valor_contrato":     "valor_convenio",
    })
    contratos_essenciais = df_contratos[[
        "id","num_contrato","descricao_tipo","descricao_modalidade",
        "descricao_objeto","descricao_situacao","descricao_nome_credor",
        "cpf_cnpj_financiador","plain_cpf_cnpj_financiador",
        "valor_contrato","calculated_valor_pago",
        "data_assinatura","data_inicio","data_termino",
    ]].copy()
    df_merged = contratos_essenciais.merge(convenios_recentes, on="plain_cpf_cnpj_financiador", how="inner")
    df_merged.drop_duplicates(subset=["id"], inplace=True)
    df_merged = df_merged[COLUNAS_CONTRATOS_COM_CONVENIOS].copy()
    print(f"  Contratos com convenios encontrados: {len(df_merged)}")
    return df_merged

def inserir_no_banco(df, tabela, conn):
    if df.empty:
        print(f"  [{tabela}] DataFrame vazio, nada a inserir.")
        return
    colunas   = list(df.columns)
    cols_sql  = ", ".join(colunas)
    registros = [tuple(limpar_valor(v) for v in row) for row in df.itertuples(index=False, name=None)]
    query     = f"INSERT INTO {tabela} ({cols_sql}) VALUES %s ON CONFLICT (id) DO NOTHING"
    try:
        with conn.cursor() as cur:
            execute_values(cur, query, registros, page_size=500)
        conn.commit()
        print(f"  [{tabela}] {len(registros)} registros inseridos.")
    except Exception as e:
        conn.rollback()
        print(f"  [{tabela}] Erro ao inserir: {e}")
        raise

async def coletar_dados():
    timeout = aiohttp.ClientTimeout(total=60)
    async with aiohttp.ClientSession(timeout=timeout) as session:
        contratos, convenios = await asyncio.gather(
            paginar(session, "contratos"),
            paginar(session, "convenios"),
        )
    return contratos, convenios

def main():
    inicio = datetime.now()
    contratos, convenios = asyncio.run(coletar_dados())
    df_contratos = criar_dataframe(contratos, "contratos")
    df_convenios = criar_dataframe(convenios, "convenios")
    df_contratos_com_convenios = criar_df_contratos_com_convenios(df_contratos, df_convenios)
    conn = conection
    try:
        inserir_no_banco(df_contratos,               "contratos",               conn)
        inserir_no_banco(df_convenios,               "convenios",               conn)
        inserir_no_banco(df_contratos_com_convenios, "contratos_com_convenios", conn)
    finally:
        conn.close()
    print(f"\n{60*chr(61)}")
    print("RESUMO FINAL")
    print(60*chr(61))
    print(f"  contratos              : {df_contratos.shape[0]} registros")
    print(f"  convenios              : {df_convenios.shape[0]} registros")
    print(f"  contratos_com_convenios: {df_contratos_com_convenios.shape[0]} registros")
    print(f"  Tempo total            : {datetime.now() - inicio}")

if __name__ == "__main__":
    main()