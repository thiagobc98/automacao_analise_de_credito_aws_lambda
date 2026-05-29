# Auto SLK Crédito

Pipeline automatizada que consulta dados de crédito e risco da [Assertiva Soluções](https://assertivasolucoes.com.br/) e sincroniza com Google Sheets via Slack.

**O que faz:**
1. Lê CPFs/CNPJs no Google Sheets com `Analisar Tombamento = Sim` e `Status = 0`
2. Consulta APIs Score e Localize da Assertiva (10 threads em paralelo)
3. Atualiza a planilha com Score, Faturamento/Renda, Débitos, Protestos, Sócios, etc.
4. Marca processados como `Status = 1` e faz upload dos logs no Google Drive

## Arquitetura

Executada na AWS com [Serverless Framework (v3)](https://www.serverless.com/):

```
Slack → API Gateway → Lambda Router → SQS FIFO → Lambda Worker → Google Sheets / Drive
```

| Lambda | Função | Timeout | Memória |
|--------|--------|---------|---------|
| `SlkRouterCredito` | Valida assinatura Slack e enfileira no SQS | 3s | 128 MB |
| `SlkWorkerCredito` | Consome fila (1 por vez), consulta Assertiva e atualiza planilha | 300s | 1 GB |

- **Region**: `us-east-2`
- **SQS**: FIFO com `batchSize: 1` (processamento sequencial) e KMS
- **Secrets Manager**: armazena credenciais Google e Assertiva

## Configuração

### Requisitos
- Python 3.11+
- [Serverless Framework (v3)](https://www.serverless.com/)
- Credenciais AWS, GCP (Service Account) e Slack

### Variáveis de Ambiente

Crie `.env` local ou configure no AWS Secrets Manager:

```env
# Google Sheets (local)
PATH_TOKEN_MASTER_LANE_SHEETS=config/credenciais_gcp.json

# Assertiva
ACCESS_TOKEN_URL=https://api.assertivasolucoes.com.br/oauth2/v3/token/
CLIENT_ID=assertiva_client_id
CLIENT_SECRET=assertiva_client_secret

# Slack
SLACK_SIGNING_SECRET=slack_signing_secret

# Opcional (fallback para sheet_id no modo interativo)
SHEET_ID=seu_google_sheets_id
```

No Lambda, as credenciais Google são carregadas via `GOOGLE_SECRET_ARN` (Secrets Manager).

## Como Usar

### Teste Local

```bash
pip install -r src/requirements.txt
python test.py local [sheet_id]        # Executa pipeline localmente
python test.py slack [sheet_id]        # Simula requisição Slack
python test.py http [url] [sheet_id]   # Testa Lambda remoto
python test.py                         # Menu interativo (lê SHEET_ID do .env)
```

Gera arquivos de log em `output/`:
- `01_dados_limpos_{timestamp}.csv` — todas as linhas da planilha
- `02_resultados_api_{timestamp}.csv` — resultados das consultas à Assertiva
- `log_ti_{timestamp}.json` — log completo para TI (todos os registros)
- `log_sucesso_{timestamp}.md` — registros com todos os campos preenchidos
- `log_correcoes_{timestamp}.md` — registros com campos faltando
- `log_erros_{timestamp}.md` — registros com erro na API

### Produção (Slack)

```
/analise-credito [sheet_id]
```

Requisição validada (HMAC-SHA256), enfileirada no SQS FIFO e processada sequencialmente. Logs enviados para o Google Drive e resumo publicado no Slack. Logs detalhados no CloudWatch.

## Mapeamento de Colunas

| Coluna | Campo | CPF | CNPJ |
|--------|-------|-----|------|
| `B` | Status (marca como `1` após processar) | ✅ | ✅ |
| `Q` | Data de Nascimento / Abertura | CPF | — |
| `AP` | Score | ✅ | ✅ |
| `AQ` | Faturamento Estimado / Renda Presumida | ✅ | ✅ |
| `AR` | Débitos | ✅ | ✅ |
| `AS` | Protestos | ✅ | ✅ |
| `AT` | Total Débitos + Protestos | ✅ | ✅ |
| `BG` | Sócios (com Score e Renda de cada CPF) | — | CNPJ |
| `BH` | Participações em Empresas | CPF | CNPJ (sócio principal) |

A planilha tem que ter a aba **"Crédito e Risco"** com colunas `STATUS` (B), `ANALISAR_TOMBAMENTO` (F), `ID` e `CPF_CNPJ`.

## Estrutura

```
auto-slk-credito/
├── src/
│   ├── SlkRouterCredito/      # Lambda: recebe Slack → enfileira SQS
│   │   └── main.py
│   ├── SlkWorkerCredito/      # Lambda: processa SQS → atualiza Sheets
│   │   ├── main.py            # Handler + dispatcher de comandos
│   │   ├── processor.py       # Pipeline em 3 etapas + geração de logs
│   │   ├── assertiva.py       # Cliente API Assertiva (Score + Localize)
│   │   └── sheets.py          # Cliente Google Sheets + upload Drive
│   └── requirements.txt
├── cloudformation/            # IaC: VPC, SQS FIFO
├── env/                       # Variáveis por ambiente (dev/prod)
├── config/                    # Credenciais GCP (não versionadas)
├── output/                    # Logs e arquivos gerados localmente
├── serverless.yaml            # Configuração AWS
└── test.py                    # Script de teste local
```

## Monitoramento e Segurança

```bash
# Acompanhar logs em tempo real
aws logs tail /aws/lambda/auto-slk-credito-prod-router --follow
aws logs tail /aws/lambda/auto-slk-credito-prod-worker --follow  # nome via iamRoleStatementsName
```

- **Validação Slack**: HMAC-SHA256 com janela de 5 minutos
- **Credenciais**: AWS Secrets Manager com KMS
- **SQS**: FIFO com `batchSize: 1` e deduplicação por `trigger_id`
- **Logs Drive**: pasta fixa `DRIVE_LOGS_FOLDER_ID` configurada em `sheets.py`
