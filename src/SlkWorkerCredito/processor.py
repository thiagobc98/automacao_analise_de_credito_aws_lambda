"""
Processador em 3 etapas:
  Etapa 1: Baixa planilha → filtra → salva CSV limpo
  Etapa 2: Le CSV limpo → consulta Assertiva → salva CSV com resultados
  Etapa 3: Le CSV resultados → batch update na planilha
"""

import csv
import json
import os
import logging
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime

import sys as _sys, os as _os
_sys.path.insert(0, _os.path.dirname(_os.path.abspath(__file__)))
del _sys, _os

import assertiva
from sheets import download_sheet, get_worksheet, upload_to_drive

logger = logging.getLogger(__name__)
from decimal import Decimal, InvalidOperation


def _formatar_numero_br(valor) -> str:
    """
    Converte numero para formato brasileiro:
    1234.56 -> 1.234,56
    """
    if valor is None:
        return ""

    texto = str(valor).strip()
    if not texto:
        return ""

    try:
        numero = Decimal(texto.replace(",", "."))
    except (InvalidOperation, ValueError):
        return texto

    return f"{numero:,.2f}".replace(",", "X").replace(".", ",").replace("X", ".")

#OUTPUT_DIR = "output"

OUTPUT_DIR = "/tmp/output" if os.environ.get("LAMBDA_TASK_ROOT") else "output"


def _timestamp():
    return datetime.now().strftime("%d-%m-%Y_%H%M%S")


def _csv_path(prefix: str, ts: str = None) -> str:
    if ts is None:
        ts = _timestamp()
    return os.path.join(OUTPUT_DIR, f"{prefix}_{ts}.csv")


def _find_latest(prefix: str) -> str:
    """Encontra o CSV mais recente com o prefixo dado."""
    files = sorted(
        [f for f in os.listdir(OUTPUT_DIR) if f.startswith(prefix) and f.endswith(".csv")],
        reverse=True,
    )
    if not files:
        raise FileNotFoundError(f"Nenhum CSV encontrado com prefixo '{prefix}' em {OUTPUT_DIR}/")
    path = os.path.join(OUTPUT_DIR, files[0])
    logger.info("Usando arquivo mais recente: %s", path)
    return path

# Campos do CSV limpo
CAMPOS_LIMPO = ["ROW", "ID", "STATUS", "ANALISAR_TOMBAMENTO", "CPF_CNPJ", "TIPO"]

# Campos do CSV de resultados
CAMPOS_RESULTADO = [
    "ROW", "ID", "CPF_CNPJ", "TIPO",
    "SCORE", "FATURAMENTO_RENDA", "DEBITOS", "PROTESTOS", "TOTAL_DEBITOS_PROTESTOS",
    "DATA_NASCIMENTO", "SOCIOS", "PARTICIPACOES_EMPRESAS",
    "STATUS_API",
]


def _safe_get(data: dict, *keys, default=""):
    current = data
    for k in keys:
        if isinstance(current, dict):
            current = current.get(k, default)
        else:
            return default
    return current if current is not None else default


def _extract_debitos(score_data: dict) -> str:
    debitos = _safe_get(score_data, "resposta", "registrosDebitos", default={})
    if not debitos or debitos == {}:
        return ""
    if isinstance(debitos, dict):
        valor = debitos.get("valorTotal", "")
        if valor:
            return str(valor)
        registros = debitos.get("list", [])
        if registros:
            return json.dumps(registros, ensure_ascii=False)
    return str(debitos)


def _extract_protestos(score_data: dict) -> str:
    valor = _safe_get(score_data, "resposta", "protestosPublicos", "valorTotal", default="")
    return str(valor) if valor else ""


def _process_socios(token: str, socios: list, cache: dict, cache_lock: threading.Lock) -> str:
    resultados = []
    for socio in socios:
        doc = socio.get("documento", "")
        nome = socio.get("nomeOuRazaoSocial", "")
        if not assertiva.is_cpf(doc):
            continue
        doc_limpo = assertiva._clean_doc(doc)
        try:
            with cache_lock:
                cached = cache.get(doc_limpo)
            if cached:
                sc, lc = cached
            else:
                sc = assertiva.score_pf(token, doc)
                lc = assertiva.localize_pf(token, doc)
                with cache_lock:
                    cache[doc_limpo] = (sc, lc)

            pontos = _safe_get(sc, "resposta", "score", "pontos", default="")
            renda = _safe_get(sc, "resposta", "rendaPresumida", "valor", default="")
            protestos = _extract_protestos(sc)
            debitos = _extract_debitos(sc)
            nasc = _safe_get(lc, "resposta", "dadosCadastrais", "dataNascimento", default="")
            resultados.append(
                f"{nome} | CPF: {doc} | Nasc: {nasc} | Score: {pontos} | "
                f"Renda: {renda} | Protestos: {protestos} | Debitos: {debitos}"
            )
        except Exception as e:
            logger.warning("Erro ao consultar socio %s: %s", doc, e)
            resultados.append(f"{nome} | CPF: {doc} | ERRO: {e}")
    return "\n".join(resultados)


def _extract_participacoes_empresas(localize_data: dict) -> str:
    """Extrae participacoesEmpresas de la respuesta de localize_pf."""
    participacoes = _safe_get(localize_data, "resposta", "participacoesEmpresas", default=[])
    if not participacoes or participacoes == []:
        return ""
    resultados = []
    for participacao in participacoes:
        nome = participacao.get("razaoSocial", "") or participacao.get("nomeEmpresa", "")
        cnpj = participacao.get("cnpj", "")
        cargo = participacao.get("cargo", "")
        if nome:
            info = f"{nome} | CNPJ: {cnpj}" if cnpj else nome
            if cargo:
                info += f" | Cargo: {cargo}"
            resultados.append(info)
    return "\n".join(resultados) if resultados else ""


# ========== ETAPA 1 ==========

def etapa1_baixar_e_filtrar(
    sheet_id: str,
    credentials_path: str = None,
    credentials_info: dict = None,
) -> str:
    """Baixa planilha completa e salva CSV com todas as linhas (sem filtro)."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    logger.info("Etapa 1: Baixando planilha...")
    rows = download_sheet(sheet_id, credentials_path=credentials_path, credentials_info=credentials_info)

    csv_path = _csv_path("01_dados_limpos")

    if not rows:
        logger.info("Nenhum dado encontrado.")
        return csv_path

    logger.info("Total de linhas na planilha: %d", len(rows))

    count = 0
    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CAMPOS_LIMPO)
        writer.writeheader()

        for i, row in enumerate(rows):
            row_number = i + 2
            status_raw = str(row.get("STATUS", "")).strip()
            analisar_raw = str(row.get("ANALISAR_TOMBAMENTO", "")).strip()
            doc = str(row.get("CPF_CNPJ", "")).strip()
            row_id = row.get("ID", "")

            doc_limpo = assertiva._clean_doc(doc) if doc else ""
            tipo = ""
            if doc:
                if assertiva.is_cnpj(doc):
                    tipo = "CNPJ"
                elif assertiva.is_cpf(doc):
                    tipo = "CPF"

            writer.writerow({
                "ROW": row_number,
                "ID": row_id,
                "STATUS": status_raw,
                "ANALISAR_TOMBAMENTO": analisar_raw,
                "CPF_CNPJ": doc_limpo,
                "TIPO": tipo,
            })
            count += 1

    logger.info("Etapa 1 concluida: %d linhas salvas. Arquivo: %s", count, csv_path)
    return csv_path


# ========== ETAPA 2 ==========

MAX_WORKERS = 10  # threads paralelas para consultas API


def _consultar_linha(api_token: str, row: dict, cache: dict, cache_lock: threading.Lock, idx: int, total: int) -> dict:
    """Consulta score + localize para uma linha. Thread-safe."""
    doc = row["CPF_CNPJ"]
    tipo = row["TIPO"]
    row_number = row["ROW"]
    row_id = row["ID"]

    logger.info("[%d/%d] Consultando %s %s (linha %s, ID=%s)", idx, total, tipo, doc, row_number, row_id)

    resultado = {
        "ROW": row_number,
        "ID": row_id,
        "CPF_CNPJ": doc,
        "TIPO": tipo,
        "SCORE": "",
        "FATURAMENTO_RENDA": "",
        "DEBITOS": "",
        "PROTESTOS": "",
        "TOTAL_DEBITOS_PROTESTOS": "",
        "DATA_NASCIMENTO": "",
        "SOCIOS": "",
        "PARTICIPACOES_EMPRESAS": "",
        "STATUS_API": "",
    }

    try:
        with cache_lock:
            cached = cache.get(doc)
        if cached:
            score_data, localize_data = cached
        elif tipo == "CNPJ":
            score_data = assertiva.score_pj(api_token, doc)
            localize_data = assertiva.localize_pj(api_token, doc)
            with cache_lock:
                cache[doc] = (score_data, localize_data)
        else:
            score_data = assertiva.score_pf(api_token, doc)
            localize_data = assertiva.localize_pf(api_token, doc)
            with cache_lock:
                cache[doc] = (score_data, localize_data)

        resultado["SCORE"] = str(_safe_get(score_data, "resposta", "score", "pontos", default=""))
        resultado["DEBITOS"] = _extract_debitos(score_data)
        resultado["PROTESTOS"] = _extract_protestos(score_data)

        try:
            val_deb = float(resultado["DEBITOS"]) if resultado["DEBITOS"] else 0
            val_pro = float(resultado["PROTESTOS"]) if resultado["PROTESTOS"] else 0
            soma = val_deb + val_pro
            resultado["TOTAL_DEBITOS_PROTESTOS"] = str(soma) if soma > 0 else ""
        except (ValueError, TypeError):
            resultado["TOTAL_DEBITOS_PROTESTOS"] = ""

        if tipo == "CNPJ":
            resultado["FATURAMENTO_RENDA"] = str(_safe_get(
                score_data, "resposta", "faturamentoEstimado", "valor", default=""
            ))
            resultado["DATA_NASCIMENTO"] = str(_safe_get(
                localize_data, "resposta", "dadosCadastrais", "dataAbertura", default=""
            ))
            socios = _safe_get(localize_data, "resposta", "socios", default=[])
            if socios and isinstance(socios, list):
                resultado["SOCIOS"] = _process_socios(api_token, socios, cache, cache_lock)
                # Extrai participacoes_empresas do socio principal (primeiro da lista)
                socio_principal = socios[0] if socios else None
                if socio_principal:
                    cpf_principal = socio_principal.get("documento", "")
                    if cpf_principal and assertiva.is_cpf(cpf_principal):
                        try:
                            with cache_lock:
                                cached = cache.get(assertiva._clean_doc(cpf_principal))
                            if cached:
                                _, localize_socio = cached
                            else:
                                localize_socio = assertiva.localize_pf(api_token, cpf_principal)
                                with cache_lock:
                                    cache[assertiva._clean_doc(cpf_principal)] = (None, localize_socio)
                            resultado["PARTICIPACOES_EMPRESAS"] = _extract_participacoes_empresas(localize_socio)
                        except Exception as e:
                            logger.warning("Erro ao extrair participacoes do socio principal %s: %s", cpf_principal, e)
        else:
            resultado["FATURAMENTO_RENDA"] = str(_safe_get(
                score_data, "resposta", "rendaPresumida", "valor", default=""
            ))
            resultado["DATA_NASCIMENTO"] = str(_safe_get(
                localize_data, "resposta", "dadosCadastrais", "dataNascimento", default=""
            ))
            resultado["PARTICIPACOES_EMPRESAS"] = _extract_participacoes_empresas(localize_data)

        resultado["STATUS_API"] = "ok"
        logger.info("  -> Score: %s | Valor: %s", resultado["SCORE"], resultado["FATURAMENTO_RENDA"])

    except Exception as e:
        logger.error("  -> ERRO: %s", e)
        resultado["STATUS_API"] = f"erro: {e}"

    return resultado


def etapa2_consultar_api(
    token_url: str,
    client_id: str,
    client_secret: str,
    csv_entrada: str = None,
    max_workers: int = MAX_WORKERS,
) -> str:
    """Le CSV limpo, consulta Assertiva em paralelo, salva CSV com resultados."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    if csv_entrada is None:
        csv_entrada = _find_latest("01_dados_limpos")

    logger.info("Etapa 2: Lendo %s", csv_entrada)
    logger.info("Gerando token Assertiva...")
    api_token = assertiva.get_token(token_url, client_id, client_secret)
    logger.info("Token gerado com sucesso.")

    with open(csv_entrada, "r", encoding="utf-8") as f:
        todas_linhas = list(csv.DictReader(f))

    # Filtra somente linhas cuja propria linha tenha:
    # F (ANALISAR_TOMBAMENTO) = Sim
    # B (STATUS) = 0
    # e CPF/CNPJ valido
    reader = []
    for row in todas_linhas:
        analisar_raw = str(row.get("ANALISAR_TOMBAMENTO", "")).strip().lower()
        status_raw = str(row.get("STATUS", "")).strip()

        if analisar_raw != "sim":
            continue
        if status_raw != "0":
            continue
        if not row.get("CPF_CNPJ", "").strip():
            continue
        if row.get("TIPO", "") not in ("CPF", "CNPJ"):
            continue

        reader.append(row)

    logger.info("Linhas para consultar apos filtro: %d de %d", len(reader), len(todas_linhas))

    if not reader:
        logger.info("Nenhuma linha para consultar (ANALISAR_TOMBAMENTO=Sim, STATUS=0, CPF/CNPJ valido).")
        csv_saida = _csv_path("02_resultados_api")
        with open(csv_saida, "w", newline="", encoding="utf-8") as f:
            csv.DictWriter(f, fieldnames=CAMPOS_RESULTADO).writeheader()
        return csv_saida

    cache = {}
    cache_lock = threading.Lock()
    total = len(reader)

    logger.info("Iniciando consultas com %d threads para %d registros...", max_workers, total)

    results = [None] * total  # preserva ordem original

    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        future_to_idx = {}
        for idx, row in enumerate(reader):
            future = executor.submit(
                _consultar_linha, api_token, row, cache, cache_lock, idx + 1, total
            )
            future_to_idx[future] = idx

        for future in as_completed(future_to_idx):
            idx = future_to_idx[future]
            try:
                results[idx] = future.result()
            except Exception as e:
                logger.error("Erro inesperado na thread (idx=%d): %s", idx, e)
                row = reader[idx]
                results[idx] = {
                    "ROW": row["ROW"], "ID": row["ID"],
                    "CPF_CNPJ": row["CPF_CNPJ"], "TIPO": row["TIPO"],
                    "SCORE": "", "FATURAMENTO_RENDA": "", "DEBITOS": "",
                    "PROTESTOS": "", "TOTAL_DEBITOS_PROTESTOS": "",
                    "DATA_NASCIMENTO": "", "SOCIOS": "",
                    "STATUS_API": f"erro: {e}",
                }

    csv_saida = _csv_path("02_resultados_api")
    with open(csv_saida, "w", newline="", encoding="utf-8") as f:
        writer = csv.DictWriter(f, fieldnames=CAMPOS_RESULTADO)
        writer.writeheader()
        writer.writerows(results)

    ok = sum(1 for r in results if r["STATUS_API"] == "ok")
    erros = total - ok
    logger.info("Etapa 2 concluida: %d ok, %d erros. Salvo em %s", ok, erros, csv_saida)
    return csv_saida


# ========== ETAPA 3 ==========

def etapa3_atualizar_planilha(
    sheet_id: str,
    csv_entrada: str = None,
    credentials_path: str = None,
    credentials_info: dict = None,
) -> int:
    """Le CSV de resultados e faz batch update na planilha."""
    if csv_entrada is None:
        csv_entrada = _find_latest("02_resultados_api")

    logger.info("Etapa 3: Lendo %s", csv_entrada)

    with open(csv_entrada, "r", encoding="utf-8") as f:
        reader = list(csv.DictReader(f))

    if not reader:
        logger.info("CSV de resultados vazio.")
        return 0

    # Filtra apenas os que deram ok
    rows_ok = [r for r in reader if r["STATUS_API"] == "ok"]
    if not rows_ok:
        logger.info("Nenhum resultado com sucesso para atualizar.")
        return 0

    cells = []
    for r in rows_ok:
        row = r["ROW"]
        tipo = r["TIPO"]

        cells.append({"range": f"AP{row}", "values": [[r["SCORE"]]]})
        cells.append({"range": f"AQ{row}", "values": [[_formatar_numero_br(r["FATURAMENTO_RENDA"])]]})
        cells.append({"range": f"AR{row}", "values": [[_formatar_numero_br(r["DEBITOS"])]]})
        cells.append({"range": f"AS{row}", "values": [[_formatar_numero_br(r["PROTESTOS"])]]})
        cells.append({"range": f"AT{row}", "values": [[_formatar_numero_br(r["TOTAL_DEBITOS_PROTESTOS"])]]})

        # Marca Status = 1 independentemente de ter voltado dados positivos da API
        # para evitar consultas repetidas nas próximas execuções.
        cells.append({"range": f"B{row}", "values": [["1"]]})

        if tipo == "CPF" and r["DATA_NASCIMENTO"]:
            cells.append({"range": f"Q{row}", "values": [[r["DATA_NASCIMENTO"]]]})

        if r["PARTICIPACOES_EMPRESAS"]:
            cells.append({"range": f"BH{row}", "values": [[r["PARTICIPACOES_EMPRESAS"]]]})

        if tipo == "CNPJ" and r["SOCIOS"]:
            cells.append({"range": f"BG{row}", "values": [[r["SOCIOS"]]]})

    logger.info("Etapa 3: Atualizando %d celulas na planilha...", len(cells))
    ws = get_worksheet(sheet_id, credentials_path=credentials_path, credentials_info=credentials_info)
    ws.batch_update(cells, value_input_option="USER_ENTERED")
    logger.info("Etapa 3 concluida: %d linhas atualizadas.", len(rows_ok))
    return len(rows_ok)


# ========== LOGS ==========

# Colunas obrigatorias por tipo de documento
_CAMPOS_CPF = {
    "SCORE": "AP",
    "FATURAMENTO_RENDA": "AQ",
    "DEBITOS": "AR",
    "PROTESTOS": "AS",
    "DATA_NASCIMENTO": "Q",
}

_CAMPOS_CNPJ = {
    "SCORE": "AP",
    "FATURAMENTO_RENDA": "AQ",
    "DEBITOS": "AR",
    "PROTESTOS": "AS",
    "SOCIOS": "BG",
    "PARTICIPACOES_EMPRESAS": "BH",
}


def _campos_por_tipo(tipo: str) -> dict:
    return _CAMPOS_CNPJ if tipo == "CNPJ" else _CAMPOS_CPF


def _classificar_linhas(rows: list) -> tuple:
    """Separa linhas completas e incompletas. Retorna (completas, incompletas)."""
    completas = []
    incompletas = []
    for r in rows:
        tipo = r["TIPO"]
        campos = _campos_por_tipo(tipo)
        faltando = [
            f"{col_sheet} ({campo})"
            for campo, col_sheet in campos.items()
            if not str(r.get(campo, "")).strip()
        ]
        if faltando:
            incompletas.append({"row": r, "faltando": faltando})
        else:
            completas.append(r)
    return completas, incompletas


def gerar_logs(
    csv_entrada: str = None,
    credentials_path: str = None,
    credentials_info: dict = None,
) -> dict:
    """Gera logs a partir do CSV de resultados, faz upload ao Drive e retorna dict com urls."""
    os.makedirs(OUTPUT_DIR, exist_ok=True)

    if csv_entrada is None:
        csv_entrada = _find_latest("02_resultados_api")

    with open(csv_entrada, "r", encoding="utf-8") as f:
        reader = list(csv.DictReader(f))

    if not reader:
        logger.info("CSV vazio, nenhum log gerado.")
        return {}

    total_linhas_planilha = 0
    total_tombamento_0 = 0
    try:
        csv_limpo = _find_latest("01_dados_limpos")
        with open(csv_limpo, "r", encoding="utf-8") as fl:
            reader_limpo = list(csv.DictReader(fl))
            total_linhas_planilha = len(reader_limpo)
            for row_l in reader_limpo:
                analisar_raw = str(row_l.get("ANALISAR_TOMBAMENTO", "")).strip().lower()
                status_raw = str(row_l.get("STATUS", "")).strip()
                if analisar_raw == "sim" and status_raw == "0":
                    total_tombamento_0 += 1
    except Exception as e:
        logger.warning(f"Nao foi possivel ler dados limpos para extrair metricas de log extras: {e}")

    total_update_status = sum(1 for r in reader if str(r.get("STATUS_API", "")).strip() == "ok")

    ts = _timestamp()
    completas, incompletas = _classificar_linhas(reader)

    # --- Log 1: TI (todos os dados em JSON) ---
    log_ti_path = os.path.join(OUTPUT_DIR, f"log_ti_{ts}.json")
    log_ti = {
        "gerado_em": datetime.now().isoformat(),
        "metricas_adicionais": {
            "total_linhas_planilha": total_linhas_planilha,
            "total_tombamento_sim_status_0": total_tombamento_0,
            "total_update_no_status": total_update_status
        },
        "total_registros_processados": len(reader),
        "completos": len(completas),
        "incompletos": len(incompletas),
        "registros": [],
    }
    for r in reader:
        tipo = r["TIPO"]
        campos = _campos_por_tipo(tipo)
        faltando = [
            f"{col_sheet} ({campo})"
            for campo, col_sheet in campos.items()
            if not str(r.get(campo, "")).strip()
        ]
        log_ti["registros"].append({
            "linha": r["ROW"],
            "id": r["ID"],
            "cpf_cnpj": r["CPF_CNPJ"],
            "tipo": tipo,
            "status_api": r["STATUS_API"],
            "score": r.get("SCORE", ""),
            "faturamento_renda": r.get("FATURAMENTO_RENDA", ""),
            "debitos": r.get("DEBITOS", ""),
            "protestos": r.get("PROTESTOS", ""),
            "total_debitos_protestos": r.get("TOTAL_DEBITOS_PROTESTOS", ""),
            "data_nascimento": r.get("DATA_NASCIMENTO", ""),
            "socios": r.get("SOCIOS", ""),
            "participacoes_empresas": r.get("PARTICIPACOES_EMPRESAS", ""),
            "completo": len(faltando) == 0,
            "colunas_faltando": faltando,
        })

    with open(log_ti_path, "w", encoding="utf-8") as f:
        json.dump(log_ti, f, ensure_ascii=False, indent=2)
    logger.info("Log TI gerado: %s", log_ti_path)

    # --- Log 2: Sucesso (MD com linhas completas) ---
    log_sucesso_path = os.path.join(OUTPUT_DIR, f"log_sucesso_{ts}.md")
    with open(log_sucesso_path, "w", encoding="utf-8") as f:
        f.write("# Log de Sucesso\n\n")
        f.write(f"**Data:** {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}  \n")
        f.write(f"**Total de linhas da planilha:** {total_linhas_planilha}  \n")
        f.write(f"**Total de tombamento = sim e status = 0:** {total_tombamento_0}  \n")
        f.write(f"**Total de update no status:** {total_update_status}  \n\n")
        f.write(f"**Registros completos (do total processado nas consultas):** {len(completas)}/{len(reader)}\n\n")

        if completas:
            f.write("| Linha | ID | CPF/CNPJ | Tipo | Score (AP) | Faturamento/Renda (AQ) | Debitos (AR) | Protestos (AS) | Total Deb+Prot (AT) | Data Nasc. | Part. Empresas (BH) |\n")
            f.write("|-------|-----|----------|------|------------|------------------------|--------------|----------------|---------------------|------------|---------------------|\n")
            for r in completas:
                part_empresas = r.get('PARTICIPACOES_EMPRESAS', '')[:30] + "..." if len(r.get('PARTICIPACOES_EMPRESAS', '')) > 30 else r.get('PARTICIPACOES_EMPRESAS', '')
                f.write(
                    f"| {r['ROW']} | {r['ID']} | {r['CPF_CNPJ']} | {r['TIPO']} "
                    f"| {r.get('SCORE', '')} | {r.get('FATURAMENTO_RENDA', '')} "
                    f"| {r.get('DEBITOS', '')} | {r.get('PROTESTOS', '')} "
                    f"| {r.get('TOTAL_DEBITOS_PROTESTOS', '')} | {r.get('DATA_NASCIMENTO', '')} | {part_empresas} |\n"
                )
        else:
            f.write("Nenhum registro completo encontrado.\n")

    logger.info("Log Sucesso gerado: %s", log_sucesso_path)

    # --- Log 3: Correcoes (MD com linhas incompletas) ---
    log_correcoes_path = os.path.join(OUTPUT_DIR, f"log_correcoes_{ts}.md")
    with open(log_correcoes_path, "w", encoding="utf-8") as f:
        f.write("# Log de Correções\n\n")
        f.write(f"**Data:** {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}  \n")
        f.write(f"**Total de linhas da planilha:** {total_linhas_planilha}  \n")
        f.write(f"**Total de tombamento = sim e status = 0:** {total_tombamento_0}  \n")
        f.write(f"**Total de update no status:** {total_update_status}  \n\n")
        f.write(f"**Registros incompletos (do total processado nas consultas):** {len(incompletas)}/{len(reader)}\n\n")

        if incompletas:
            f.write("| Linha | ID | CPF/CNPJ | Tipo | Colunas Faltando |\n")
            f.write("|-------|-----|----------|------|------------------|\n")
            for item in incompletas:
                r = item["row"]
                cols = ", ".join(item["faltando"])
                f.write(
                    f"| {r['ROW']} | {r['ID']} | {r['CPF_CNPJ']} | {r['TIPO']} "
                    f"| {cols} |\n"
                )
        else:
            f.write("Todos os registros estao completos!\n")

    logger.info("Log Correcoes gerado: %s", log_correcoes_path)

    # --- Log 4: Erros (linhas onde STATUS_API != "ok") ---
    erros = [r for r in reader if str(r.get("STATUS_API", "")).strip().lower() != "ok"]
    log_erros_path = os.path.join(OUTPUT_DIR, f"log_erros_{ts}.md")
    with open(log_erros_path, "w", encoding="utf-8") as f:
        f.write("# Log de Erros\n\n")
        f.write(f"**Data:** {datetime.now().strftime('%d/%m/%Y %H:%M:%S')}  \n")
        f.write(f"**Registros com erro na API:** {len(erros)}/{len(reader)}\n\n")
        if erros:
            f.write("| Linha | ID | CPF/CNPJ | Tipo | Status API |\n")
            f.write("|-------|-----|----------|------|------------|\n")
            for r in erros:
                f.write(
                    f"| {r['ROW']} | {r['ID']} | {r['CPF_CNPJ']} | {r['TIPO']} "
                    f"| {r.get('STATUS_API', '')} |\n"
                )
        else:
            f.write("Nenhum erro encontrado.\n")
    logger.info("Log Erros gerado: %s", log_erros_path)

    # --- Upload para o Google Drive ---
    drive_links = {}
    if credentials_path or credentials_info:
        log_files = {
            "ti": log_ti_path,
            "sucesso": log_sucesso_path,
            "correcoes": log_correcoes_path,
            "erros": log_erros_path,
        }
        for key, path in log_files.items():
            try:
                url = upload_to_drive(
                    path,
                    credentials_path=credentials_path,
                    credentials_info=credentials_info,
                )
                drive_links[key] = url
                logger.info("Upload Drive OK: %s -> %s", os.path.basename(path), url)
            except Exception as e:
                logger.warning("Falha no upload Drive (%s): %s", os.path.basename(path), e)
                drive_links[key] = None

    return {
        "ti": log_ti_path,
        "sucesso": log_sucesso_path,
        "correcoes": log_correcoes_path,
        "erros": log_erros_path,
        "drive_links": drive_links,
        "metrics": {
            "total_linhas_planilha": total_linhas_planilha,
            "total_tombamento_sim_status_0": total_tombamento_0,
            "total_update_no_status": total_update_status,
            "total_processados": len(reader),
            "completos": len(completas),
            "incompletos": len(incompletas),
            "erros_api": len(erros),
        }
    }
