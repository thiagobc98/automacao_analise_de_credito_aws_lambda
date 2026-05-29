"""
Lambda Worker: Consome fila SQS e processa pipeline de analise de credito

Event (SQS):
{
    "Records": [
        {
            "body": "{\"command_type\": \"analise-credito\", \"command_text\": \"[sheet_id]\", \"response_url\": \"...\"}",
        }
    ]
}
"""
try:
    import unzip_requirements  # noqa: F401 — unpacks .requirements.zip when zip:true in serverless-python-requirements
except ImportError:
    pass



import json
import boto3
import os
import logging
import sys
from typing import Any, Callable

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sys.path.append(os.path.dirname(__file__))

from processor import (
    etapa1_baixar_e_filtrar,
    etapa2_consultar_api,
    etapa3_atualizar_planilha,
    gerar_logs,
)

# --- Variaveis de Ambiente ---
GOOGLE_SECRET_ARN: str = os.environ.get('GOOGLE_SECRET_ARN', '')

# --- Clientes AWS e Cache ---
_secrets_manager = None
CACHED_SECRET: dict | None = None


def _get_secrets_manager():
    global _secrets_manager
    if _secrets_manager is None:
        _secrets_manager = boto3.client('secretsmanager')
    return _secrets_manager


# ===============================================================
# GOOGLE AUTH
# ===============================================================
def get_google_credentials() -> tuple:
    """
    Retorna (credentials_path, credentials_info).
    - Local: usa PATH_TOKEN_MASTER_LANE_SHEETS (arquivo JSON)
    - Lambda: usa GOOGLE_SECRET_ARN (Secrets Manager)
    """
    global CACHED_SECRET

    # Modo local: carrega credenciais de arquivo
    local_creds_path = os.environ.get('PATH_TOKEN_MASTER_LANE_SHEETS')
    if local_creds_path:
        logger.info(f"Usando credenciais do Google do arquivo local: {local_creds_path}")
        return local_creds_path, None

    # Modo Lambda: busca do Secrets Manager
    if not GOOGLE_SECRET_ARN:
        raise ValueError("GOOGLE_SECRET_ARN nao configurado e PATH_TOKEN_MASTER_LANE_SHEETS nao encontrado")

    if CACHED_SECRET:
        return None, CACHED_SECRET

    logger.info("Buscando credenciais do Google no Secrets Manager...")
    response = _get_secrets_manager().get_secret_value(SecretId=GOOGLE_SECRET_ARN)
    CACHED_SECRET = json.loads(response['SecretString'])
    return None, CACHED_SECRET


# ===============================================================
# SLACK RESPONSE
# ===============================================================
def notify_slack(response_url, message: str) -> None:
    if not response_url:
        logger.debug("response_url nao disponivel, notificacao silenciada")
        return

    try:
        import requests
        payload = {
            "text": message,
            "response_type": "in_channel"
        }
        requests.post(
            response_url,
            json=payload,
            headers={'Content-type': 'application/json'},
            timeout=3
        )
    except Exception as e:
        logger.warning(f"Erro ao notificar Slack: {e}")


def _notify_slack_success(response_url, sheet_id: str, metrics: dict, drive_links: dict) -> None:
    if not metrics:
        metrics = {}
    if not drive_links:
        drive_links = {}

    total_linhas = metrics.get('total_linhas_planilha', 0)
    total_tombamento = metrics.get('total_tombamento_sim_status_0', 0)
    total_processados = metrics.get('total_processados', 0)
    completos = metrics.get('completos', 0)
    incompletos = metrics.get('incompletos', 0)
    atualizados = metrics.get('total_update_no_status', 0)
    erros_api = metrics.get('erros_api', 0)

    def _link(key: str, label: str) -> str:
        url = drive_links.get(key)
        return f"<{url}|{label}>" if url else label

    msg = (
        f"Planilha `{sheet_id}` processada com sucesso!\n"
        f"Linhas da planilha: {total_linhas}\n"
        f"Tombamento = Sim, Status = 0: {total_tombamento}\n"
        f"Processados: {total_processados} | Completos: {completos} | Incompletos: {incompletos} | Erros API: {erros_api}\n"
        f"Atualizados na planilha: {atualizados}\n\n"
    )
    notify_slack(response_url, msg)


def _notify_slack_error(response_url, sheet_id: str, error_msg: str) -> None:
    notify_slack(response_url, f"Erro ao processar planilha `{sheet_id}`:\n```{error_msg[:500]}```")


# ===============================================================
# PROCESSAMENTO PRINCIPAL
# ===============================================================
def processar_analise_credito(payload: dict) -> None:
    response_url = payload.get('response_url')
    sheet_id = payload.get('command_text', '').strip()

    if not sheet_id:
        msg = "sheet_id nao informado. Use: /analise-credito [id_da_planilha]"
        logger.error(msg)
        notify_slack(response_url, msg)
        return

    notify_slack(response_url, f"Iniciando analise de credito para planilha: `{sheet_id}`")

    logger.info(f"Sheet ID: {sheet_id}")

    # Credenciais do Google
    credentials_path, credentials_info = get_google_credentials()

    # Credenciais Assertiva
    token_url = os.getenv('ACCESS_TOKEN_URL')
    client_id = os.getenv('CLIENT_ID')
    client_secret = os.getenv('CLIENT_SECRET')

    if not all([token_url, client_id, client_secret]):
        msg = "Credenciais Assertiva nao configuradas (ACCESS_TOKEN_URL, CLIENT_ID, CLIENT_SECRET)"
        logger.error(msg)
        notify_slack(response_url, msg)
        raise ValueError("Missing Assertiva credentials")

    try:
        # Etapa 1: Baixar e Filtrar
        logger.info("Etapa 1: Baixar e Filtrar")
        csv_limpo = etapa1_baixar_e_filtrar(
            sheet_id,
            credentials_path=credentials_path,
            credentials_info=credentials_info,
        )
        logger.info(f"Etapa 1 concluida: {csv_limpo}")

        # Etapa 2: Consultar API Assertiva
        logger.info("Etapa 2: Consultar API Assertiva")
        csv_resultados = etapa2_consultar_api(
            token_url,
            client_id,
            client_secret,
            csv_entrada=csv_limpo,
        )
        logger.info(f"Etapa 2 concluida: {csv_resultados}")

        # Etapa 3: Atualizar Planilha
        logger.info("Etapa 3: Atualizar Planilha")
        etapa3_atualizar_planilha(
            sheet_id,
            csv_entrada=csv_resultados,
            credentials_path=credentials_path,
            credentials_info=credentials_info,
        )
        logger.info("Etapa 3 concluida: Planilha atualizada")

        # Gerar Logs
        logger.info("Gerando Logs")
        try:
            logs = gerar_logs(
                    csv_entrada=csv_resultados,
                    credentials_path=credentials_path,
                    credentials_info=credentials_info,
                )
            if logs:
                logger.info(f"Log TI:        {logs.get('ti', 'N/A')}")
                logger.info(f"Log Sucesso:   {logs.get('sucesso', 'N/A')}")
                logger.info(f"Log Correcoes: {logs.get('correcoes', 'N/A')}")
                logger.info(f"Log Erros:     {logs.get('erros', 'N/A')}")
                _notify_slack_success(
                        response_url,
                        sheet_id,
                        logs.get('metrics', {}),
                        logs.get('drive_links', {}),
                    )
        except Exception as e:
            logger.error(f"Erro ao gerar logs: {str(e)}")
            # Nao falhar se logs falharem

        logger.info("PROCESSAMENTO CONCLUIDO COM SUCESSO!")

    except Exception as e:
        import traceback
        logger.error(f"Erro ao processar planilha {sheet_id}: {str(e)}")
        traceback.print_exc()
        _notify_slack_error(response_url, sheet_id, str(e))
        raise


# ===============================================================
# DISPATCHER
# ===============================================================
COMMAND_DISPATCHER: dict[str, Callable[[dict], None]] = {
    'analise-credito': processar_analise_credito,
}


# ===============================================================
# HANDLER PRINCIPAL
# ===============================================================
def lambda_handler(event: dict, context: Any) -> dict:
    logger.info("Evento recebido: %s", json.dumps(event))

    records = event.get('Records', [event])

    for record in records:
        payload = {}
        try:
            payload_body = record.get('body') if isinstance(record, dict) else record
            payload = json.loads(payload_body) if isinstance(payload_body, str) else payload_body

            logger.info("Payload: %s", json.dumps(payload, indent=2))

            command_type = payload.get('command_type', '').strip().lower()
            command_text = payload.get('command_text', '').lower()
            response_url = payload.get('response_url')

            # Fallback inteligente
            if not command_type and 'analise' in command_text:
                command_type = 'analise-credito'

            if not command_type:
                msg = "command_type nao identificado"
                logger.error(msg)
                notify_slack(response_url, msg)
                continue

            logger.info(f"Executando comando: {command_type}")

            if command_type in COMMAND_DISPATCHER:
                COMMAND_DISPATCHER[command_type](payload)
            else:
                available = ', '.join(COMMAND_DISPATCHER.keys())
                msg = f"Comando desconhecido: {command_type}\nDisponiveis: {available}"
                logger.error(msg)
                notify_slack(response_url, msg)

        except Exception as e:
            logger.error(f"ERRO CRITICO: {e}")
            try:
                notify_slack(payload.get('response_url'), f"Erro inesperado: {str(e)}")
            except Exception:
                pass

    return {
        'statusCode': 200,
        'body': 'Processamento concluido'
    }
