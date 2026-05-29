"""
Lambda Router: Recebe requisições do Slack e envia para fila SQS FIFO

Função:
1. Recebe POST do Slack (ou HTTP manual)
2. Valida assinatura Slack (HMAC-SHA256)
3. Extrai sheet_id do payload
4. Envia para SQS FIFO de forma assíncrona
5. Responde ao Slack em < 3 segundos
"""

import json
import os
import hmac
import hashlib
import base64
import time
import boto3
import logging
# from datetime import datetime, timezone  # removido: não mais necessário
from urllib.parse import parse_qs

logger = logging.getLogger()
logger.setLevel(logging.INFO)

sqs = boto3.client('sqs')

# --- Variáveis de Ambiente (lidas no módulo, falham rápido se ausentes) ---
SLACK_SIGNING_SECRET = os.environ['SLACK_SIGNING_SECRET']
QUEUE_URL = os.environ['QUEUE_URL']


def lambda_handler(event, context):
    body_str = event.get('body', '')

    # Decodifica body base64 (API Gateway pode enviar assim)
    if event.get('isBase64Encoded', False):
        body_str = base64.b64decode(body_str).decode('utf-8')

    # Headers normalizados para lowercase (compatível com API GW v1 e v2)
    headers = {k.lower(): v for k, v in event.get('headers', {}).items()}

    # 1. Validar assinatura Slack
    if not _verify_slack_signature(headers, body_str):
        logger.warning("❌ Verificação de assinatura falhou")
        return _response(401, 'Verificação falhou.')

    logger.info("✅ Assinatura Slack válida")

    # 2. Parse do body como dict flat (sem listas)
    parsed_body = {k: v[0] for k, v in parse_qs(body_str).items()}

    user_id = parsed_body.get('user_id')

    channel_name = parsed_body.get('channel_name')
    channel_id = parsed_body.get('channel_id')

    trigger_id = parsed_body.get('trigger_id')
    slack_command = parsed_body.get('command', '').replace('/', '').strip().lower()

    #CANAL_PERMITIDO = "C096HLFGTJN"
    CANAL_PERMITIDO = "C0ATZCD79ME"  # coloca o ID real do canal #chame-credito-e-risco

    if slack_command == 'analise-credito':
        if not channel_id:
            logger.warning("⚠️ channel_id não veio no payload")

        elif channel_id != CANAL_PERMITIDO:
            logger.warning(f"🚫 Comando usado no canal errado: {channel_id}")

            return _response(200, {
                'response_type': 'ephemeral',
                'text': f'🚫 Este comando só pode ser usado no canal <#{CANAL_PERMITIDO}>'
            })

    logger.info(f"🔎 Comando recebido: {slack_command}")

    # 3. Definir command_type com base no slash command
    command_type = slack_command or 'analise-credito'

    if slack_command == 'analise-credito':
        command_type = 'analise-credito'

    logger.info(f"🧭 Tipo de comando: {command_type}")

    # 4. Construir payload para SQS FIFO
    # Removido: sheet_id, triggered_at, source, channel_id, user_id
    message_payload = {
        'response_url': parsed_body.get('response_url'),
        'user_name': parsed_body.get('user_name'),
        'command_text': parsed_body.get('text', '').strip(),
        'command_type': command_type,
    }

    logger.info(f"📤 Payload enviado para SQS: {json.dumps(message_payload)}")

    # 5. ✅ Responder ao Slack ANTES do envio ao SQS (garante resposta < 3s)
    response = _response(200, {
        'response_type': 'ephemeral',
        "text": f"✅ Solicitação recebida de <@{user_id}>! Seu comando está sendo processado... ⏳"
    })

    # 6. Enviar para SQS FIFO (erro não afeta resposta ao Slack)
    # queue_url = os.environ.get('QUEUE_URL')  # removido: lido no módulo
    # if not queue_url:
    #     logger.error("❌ QUEUE_URL não configurado")
    #     return _response(500, 'Queue URL not configured')
    try:
        sqs.send_message(
            QueueUrl=QUEUE_URL,
            MessageBody=json.dumps(message_payload),
            MessageGroupId=command_type,
            # trigger_id garante deduplicação única por requisição Slack
            MessageDeduplicationId=trigger_id or str(time.time()),
        )
        logger.info(f"✅ Mensagem enfileirada com trigger_id={trigger_id}")
    except Exception as e:
        logger.error(f"❌ Erro ao enviar para SQS: {e}")
        # return _response(500, 'Erro interno ao enfileirar a tarefa.')  # removido: não expõe erro ao Slack

    return response


# def _validate_slack_signature(
#     signing_secret: str,
#     timestamp: str,
#     body: str,
#     slack_signature: str,
#     max_age_seconds: int = 300
# ) -> tuple:
#     """
#     Valida assinatura HMAC-SHA256 de uma requisição Slack
#
#     Returns:
#         (is_valid: bool, error_message: str)
#     """
#     try:
#         timestamp_int = int(timestamp)
#     except ValueError:
#         return False, "Invalid timestamp format"
#
#     # Verificar age da requisição (máximo 5 minutos)
#     current_time = int(datetime.now(timezone.utc).timestamp())
#     age = abs(current_time - timestamp_int)
#
#     if age > max_age_seconds:
#         return False, f"Request too old ({age}s > {max_age_seconds}s)"
#
#     # Construir basestring conforme padrão Slack
#     basestring = f"v0:{timestamp}:{body}"
#
#     # Calcular assinatura esperada
#     expected_signature = f"v0={hmac.new(
#         signing_secret.encode(),
#         basestring.encode(),
#         hashlib.sha256
#     ).hexdigest()}"
#
#     # Comparar com segurança (timing-safe comparison)
#     is_valid = hmac.compare_digest(slack_signature, expected_signature)
#
#     if not is_valid:
#         return False, "Signature mismatch"
#
#     return True, ""


def _verify_slack_signature(headers: dict, body: str, max_age: int = 300) -> bool:
    """Verifica assinatura HMAC-SHA256 da requisição Slack. Retorna True se válida."""
    # signing_secret = os.environ.get('SLACK_SIGNING_SECRET', '')
    # if not signing_secret:
    #     logger.error("❌ SLACK_SIGNING_SECRET não configurado")
    #     return False
    signing_secret = SLACK_SIGNING_SECRET

    timestamp = headers.get('x-slack-request-timestamp', '0')
    slack_sig = headers.get('x-slack-signature', '')

    try:
        if abs(time.time() - int(timestamp)) > max_age:
            logger.warning("❌ Requisição expirada")
            return False
    except ValueError:
        return False

    basestring = f'v0:{timestamp}:{body}'.encode('utf-8')
    expected = 'v0=' + hmac.new(signing_secret.encode('utf-8'), basestring, hashlib.sha256).hexdigest()

    return hmac.compare_digest(expected, slack_sig)


def _response(status_code: int, body):
    """Construir resposta HTTP"""
    if isinstance(body, dict):
        body_str = json.dumps(body)
    else:
        body_str = json.dumps({'message': body}) if isinstance(body, str) else body

    return {
        'statusCode': status_code,
        'body': body_str,
        'headers': {
            'Content-Type': 'application/json'
        }
    }
