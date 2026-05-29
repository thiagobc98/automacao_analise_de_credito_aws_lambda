# -*- coding: utf-8 -*-
"""
🧪 Teste Único para Auto SLK Crédito

Uso:
    python test.py local {sheet_id}          # Teste local simples
    python test.py slack {sheet_id}          # Simula requisição Slack
    python test.py http {url} {sheet_id}     # Testa HTTP remotamente
    python test.py                           # Menu interativo

Exemplos:
    python test.py local meu-sheet-123
    python test.py slack meu-sheet-123
    python test.py http https://xxx.execute-api.us-east-2.amazonaws.com/processar meu-sheet-123
"""

import sys
import json
import os
import hmac
import hashlib
import logging
from datetime import datetime, timezone
from urllib.parse import urlencode, parse_qs
from dotenv import load_dotenv
import requests

# Configurar encoding para Windows (suportar emojis)
if sys.platform == 'win32':
    import io
    sys.stdout = io.TextIOWrapper(sys.stdout.buffer, encoding='utf-8')
    sys.stderr = io.TextIOWrapper(sys.stderr.buffer, encoding='utf-8')

load_dotenv()

from src.SlkWorkerCredito.processor import (
    etapa1_baixar_e_filtrar,
    etapa2_consultar_api,
    etapa3_atualizar_planilha,
    gerar_logs,
)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
)


def print_banner(titulo):
    """Imprime banner"""
    print("\n" + "=" * 70)
    print(titulo)
    print("=" * 70)


def run_local_test(sheet_id: str):
    """Teste local (sem Slack)"""
    print_banner("🧪 TESTE LOCAL (Sem Slack)")

    print(f"📄 Sheet ID: {sheet_id}")
    print(f"⚙️  Executando pipeline completa...")
    print("-" * 70)

    credentials_path = os.getenv("PATH_TOKEN_MASTER_LANE_SHEETS")
    token_url = os.getenv("ACCESS_TOKEN_URL")
    client_id = os.getenv("CLIENT_ID")
    client_secret = os.getenv("CLIENT_SECRET")

    csv_limpo = None
    csv_resultados = None

    try:
        # Etapa 1
        print("\n1️⃣  Etapa 1: Baixar e Filtrar")
        print("-" * 70)
        if not credentials_path:
            print("   ⚠️  PATH_TOKEN_MASTER_LANE_SHEETS não definido")
        else:
            csv_limpo = etapa1_baixar_e_filtrar(sheet_id, credentials_path=credentials_path)
            print(f"   ✅ CSV limpo gerado: {csv_limpo}")

        # Etapa 2
        print("\n2️⃣  Etapa 2: Consultar API Assertiva")
        print("-" * 70)
        if not all([token_url, client_id, client_secret]):
            print("   ⚠️  Credenciais Assertiva não definidas")
        else:
            csv_resultados = etapa2_consultar_api(
                token_url, client_id, client_secret, csv_entrada=csv_limpo
            )
            print(f"   ✅ CSV resultados gerado: {csv_resultados}")

        # Etapa 3
        print("\n3️⃣  Etapa 3: Atualizar Planilha")
        print("-" * 70)
        if not credentials_path:
            print("   ⚠️  PATH_TOKEN_MASTER_LANE_SHEETS não definido")
        else:
            etapa3_atualizar_planilha(
                sheet_id, csv_entrada=csv_resultados, credentials_path=credentials_path
            )
            print(f"   ✅ Planilha atualizada")

        # Logs
        print("\n📊 Gerando Logs")
        print("-" * 70)
        logs = gerar_logs(csv_entrada=csv_resultados)
        if logs:
            print(f"   ✅ TI (JSON):      {logs['ti']}")
            print(f"   ✅ Sucesso (MD):   {logs['sucesso']}")
            print(f"   ✅ Correcoes (MD): {logs['correcoes']}")

        print_banner("✨ TESTE LOCAL CONCLUÍDO COM SUCESSO!")

    except Exception as e:
        print(f"\n❌ ERRO: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


def generate_slack_signature(signing_secret: str, timestamp: str, body: str) -> str:
    """Gera assinatura válida Slack para testes"""
    basestring = f"v0:{timestamp}:{body}"
    hex_signature = hmac.new(
        signing_secret.encode(),
        basestring.encode(),
        hashlib.sha256
    ).hexdigest()
    signature = f"v0={hex_signature}"
    return signature


def run_slack_test(sheet_id: str):
    """Simula requisição Slack"""
    print_banner("🔔 SIMULANDO REQUISIÇÃO SLACK")

    signing_secret = os.getenv("SLACK_SIGNING_SECRET")
    if not signing_secret:
        print("❌ ERRO: SLACK_SIGNING_SECRET não definido no .env")
        sys.exit(1)

    # Construir payload Slack
    slack_payload = {
        "token": "verify_token",
        "team_id": "T123456",
        "team_domain": "myworkspace",
        "channel_id": "C123456",
        "channel_name": "general",
        "user_id": "U123456",
        "user_name": "testuser",
        "command": "/processar-credito",
        "text": sheet_id,
        "response_url": "https://hooks.slack.com/commands/test",
        "trigger_id": "123456.789012.abcdef",
    }

    body = urlencode(slack_payload)
    timestamp = str(int(datetime.now(timezone.utc).timestamp()))
    slack_signature = generate_slack_signature(signing_secret, timestamp, body)

    print(f"📄 Sheet ID: {sheet_id}")
    print(f"🔐 Assinatura Slack (válida): {slack_signature[:30]}...")
    print(f"⏰ Timestamp: {timestamp}")
    print(f"\n📨 Body (form-encoded):")
    print(f"   {body[:80]}...")

    print_banner("⚙️  EXECUTANDO PIPELINE (3 ETAPAS)")

    credentials_path = os.getenv("PATH_TOKEN_MASTER_LANE_SHEETS")
    token_url = os.getenv("ACCESS_TOKEN_URL")
    client_id = os.getenv("CLIENT_ID")
    client_secret = os.getenv("CLIENT_SECRET")

    csv_limpo = None
    csv_resultados = None

    try:
        # Etapa 1
        print("\n1️⃣  Etapa 1: Baixar e Filtrar")
        print("-" * 70)
        if not credentials_path:
            print("   ⚠️  PATH_TOKEN_MASTER_LANE_SHEETS não definido")
        else:
            csv_limpo = etapa1_baixar_e_filtrar(sheet_id, credentials_path=credentials_path)
            print(f"   ✅ CSV limpo gerado: {csv_limpo}")

        # Etapa 2
        print("\n2️⃣  Etapa 2: Consultar API Assertiva")
        print("-" * 70)
        if not all([token_url, client_id, client_secret]):
            print("   ⚠️  Credenciais Assertiva não definidas")
        else:
            csv_resultados = etapa2_consultar_api(
                token_url, client_id, client_secret, csv_entrada=csv_limpo
            )
            print(f"   ✅ CSV resultados gerado: {csv_resultados}")

        # Etapa 3
        print("\n3️⃣  Etapa 3: Atualizar Planilha")
        print("-" * 70)
        if not credentials_path:
            print("   ⚠️  PATH_TOKEN_MASTER_LANE_SHEETS não definido")
        else:
            etapa3_atualizar_planilha(
                sheet_id, csv_entrada=csv_resultados, credentials_path=credentials_path
            )
            print(f"   ✅ Planilha atualizada")

        # Logs
        print("\n📊 Gerando Logs")
        print("-" * 70)
        logs = gerar_logs(csv_entrada=csv_resultados)
        if logs:
            print(f"   ✅ TI (JSON):      {logs['ti']}")
            print(f"   ✅ Sucesso (MD):   {logs['sucesso']}")
            print(f"   ✅ Correcoes (MD): {logs['correcoes']}")

        print_banner("✨ SIMULAÇÃO SLACK CONCLUÍDO COM SUCESSO!")

        # Simular resposta ao Slack
        print("\n📤 Resposta para Slack:")
        response = {
            "response_type": "in_channel",
            "text": f"✅ Processamento concluído!",
            "blocks": [
                {
                    "type": "section",
                    "text": {
                        "type": "mrkdwn",
                        "text": f"✅ *Processamento de Crédito e Risco*\n\n"
                        f"📄 Planilha: `{sheet_id}`\n"
                        f"✨ Status: Concluído com sucesso",
                    },
                }
            ],
        }
        print(json.dumps(response, indent=2, ensure_ascii=False))

    except Exception as e:
        print(f"\n❌ ERRO: {str(e)}")
        import traceback
        traceback.print_exc()
        sys.exit(1)


def run_http_test(url: str, sheet_id: str):
    """Testa requisições HTTP contra Lambda"""
    print_banner("🌐 TESTE HTTP REMOTAMENTE")

    signing_secret = os.getenv("SLACK_SIGNING_SECRET")

    print(f"📨 URL: {url}")
    print(f"📄 Sheet ID: {sheet_id}")

    if signing_secret:
        # Teste COM validação Slack
        print("\n" + "=" * 70)
        print("✅ TESTE 1: COM VALIDAÇÃO SLACK")
        print("=" * 70)

        slack_payload = {
            "token": "verify_token",
            "team_id": "T123456",
            "channel_id": "C123456",
            "user_id": "U123456",
            "command": "/processar-credito",
            "text": sheet_id,
            "response_url": "https://hooks.slack.com/commands/test",
            "trigger_id": "123456.789012.abcdef",
        }

        body = urlencode(slack_payload)
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        slack_signature = generate_slack_signature(signing_secret, timestamp, body)

        headers = {
            "X-Slack-Request-Timestamp": timestamp,
            "X-Slack-Signature": slack_signature,
            "Content-Type": "application/x-www-form-urlencoded",
        }

        print(f"\n🔐 Signature: {slack_signature[:30]}...")
        print(f"⏳ Enviando requisição...")

        try:
            response = requests.post(url, data=body, headers=headers, timeout=10)
            print(f"\n✅ Status: {response.status_code}")
            print(f"📝 Response:")
            try:
                print(json.dumps(response.json(), indent=2, ensure_ascii=False))
            except:
                print(response.text)
        except Exception as e:
            print(f"\n❌ Erro: {str(e)}")

    # Teste SEM validação Slack
    print("\n" + "=" * 70)
    print("🌐 TESTE 2: SEM VALIDAÇÃO SLACK (HTTP simples)")
    print("=" * 70)

    payload = {
        "sheet_id": sheet_id,
        "source": "manual_test",
    }

    headers = {
        "Content-Type": "application/json",
    }

    print(f"\n📦 Payload: {json.dumps(payload)}")
    print(f"⏳ Enviando requisição...")

    try:
        response = requests.post(url, json=payload, headers=headers, timeout=10)
        print(f"\n✅ Status: {response.status_code}")
        print(f"📝 Response:")
        try:
            print(json.dumps(response.json(), indent=2, ensure_ascii=False))
        except:
            print(response.text)
    except Exception as e:
        print(f"\n❌ Erro: {str(e)}")

    # Gerar curl commands
    if signing_secret:
        print("\n" + "=" * 70)
        print("📋 COMANDO CURL COM SLACK")
        print("=" * 70)
        slack_payload = {
            "token": "verify_token",
            "team_id": "T123456",
            "channel_id": "C123456",
            "user_id": "U123456",
            "command": "/processar-credito",
            "text": sheet_id,
            "response_url": "https://hooks.slack.com/commands/test",
            "trigger_id": "123456.789012.abcdef",
        }
        body = urlencode(slack_payload)
        timestamp = str(int(datetime.now(timezone.utc).timestamp()))
        slack_signature = generate_slack_signature(signing_secret, timestamp, body)

        print(f"""
curl -X POST "{url}" \\
  -H "X-Slack-Request-Timestamp: {timestamp}" \\
  -H "X-Slack-Signature: {slack_signature}" \\
  -H "Content-Type: application/x-www-form-urlencoded" \\
  -d "{body}"
""")

    print("\n" + "=" * 70)
    print("📋 COMANDO CURL SEM SLACK")
    print("=" * 70)
    print(f"""
curl -X POST "{url}" \\
  -H "Content-Type: application/json" \\
  -d '{json.dumps(payload)}'
""")


def main():
    if len(sys.argv) < 2:
        # Menu minimalista
        sheet_id = input("Sheet ID: ").strip()
        if not sheet_id:
            sheet_id = os.getenv("SHEET_ID")
        if not sheet_id:
            print("❌ Sheet ID não fornecido!")
            sys.exit(1)
        run_local_test(sheet_id)
    else:
        mode = sys.argv[1].lower()

        if mode == "local":
            if len(sys.argv) < 3:
                sheet_id = os.getenv("SHEET_ID")
            else:
                sheet_id = sys.argv[2]

            if not sheet_id:
                print("❌ Sheet ID não fornecido!")
                print("Uso: python test.py local {sheet_id}")
                sys.exit(1)

            run_local_test(sheet_id)

        elif mode == "slack":
            if len(sys.argv) < 3:
                sheet_id = os.getenv("SHEET_ID")
            else:
                sheet_id = sys.argv[2]

            if not sheet_id:
                print("❌ Sheet ID não fornecido!")
                print("Uso: python test.py slack {sheet_id}")
                sys.exit(1)

            run_slack_test(sheet_id)

        elif mode == "http":
            if len(sys.argv) < 4:
                print("❌ URL e Sheet ID obrigatórios!")
                print("Uso: python test.py http {url} {sheet_id}")
                sys.exit(1)

            url = sys.argv[2]
            sheet_id = sys.argv[3]
            run_http_test(url, sheet_id)

        else:
            print("❌ Modo inválido!")
            print("\nModos disponíveis:")
            print("  local   - Teste local (sem Slack)")
            print("  slack   - Simular requisição Slack")
            print("  http    - Teste HTTP remotamente")
            sys.exit(1)


if __name__ == "__main__":
    main()
