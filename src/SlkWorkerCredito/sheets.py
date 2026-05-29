import os
import mimetypes

import gspread
from google.oauth2.service_account import Credentials

SHEET_NAME = "Crédito e Risco"
COLUMNS = {"A": 0, "B": 1, "F": 5, "N": 13}
SCOPES = [
    "https://www.googleapis.com/auth/spreadsheets",
    "https://www.googleapis.com/auth/drive",
]

DRIVE_LOGS_FOLDER_ID = "1kud57MsJjig7d4Lcas0gd_gC0SX472Er"


def _get_creds(credentials_path: str = None, credentials_info: dict = None) -> Credentials:
    if credentials_path:
        return Credentials.from_service_account_file(credentials_path, scopes=SCOPES)
    elif credentials_info:
        return Credentials.from_service_account_info(credentials_info, scopes=SCOPES)
    raise ValueError("Forneça credentials_path ou credentials_info.")


def _get_client_from_file(credentials_path: str) -> gspread.Client:
    return gspread.authorize(_get_creds(credentials_path=credentials_path))


def _get_client_from_dict(credentials_info: dict) -> gspread.Client:
    return gspread.authorize(_get_creds(credentials_info=credentials_info))


def upload_to_drive(
    local_path: str,
    credentials_path: str = None,
    credentials_info: dict = None,
    folder_id: str = DRIVE_LOGS_FOLDER_ID,
) -> str:
    """
    Faz upload de um arquivo local para o Google Drive.

    Returns:
        URL de visualização do arquivo no Drive.
    """
    from googleapiclient.discovery import build
    from googleapiclient.http import MediaFileUpload

    creds = _get_creds(credentials_path=credentials_path, credentials_info=credentials_info)
    service = build("drive", "v3", credentials=creds, cache_discovery=False)

    file_name = os.path.basename(local_path)
    mime_type, _ = mimetypes.guess_type(local_path)
    mime_type = mime_type or "application/octet-stream"

    uploaded = service.files().create(
        body={"name": file_name, "parents": [folder_id]},
        media_body=MediaFileUpload(local_path, mimetype=mime_type),
        fields="id",
        supportsAllDrives=True,
    ).execute()

    file_id = uploaded.get("id")
    return f"https://drive.google.com/file/d/{file_id}/view"


def download_sheet(sheet_id: str, credentials_path: str = None, credentials_info: dict = None) -> list[dict]:
    """
    Baixa a aba 'Crédito e Risco' e retorna apenas as colunas A, B, F, N.

    Args:
        sheet_id: ID da planilha do Google Sheets.
        credentials_path: Caminho para o JSON da Service Account (uso local).
        credentials_info: Dicionário com as credenciais (uso na Lambda via Secrets Manager).

    Returns:
        Lista de dicts com as chaves: ID, STATUS, ANALISAR_TOMBAMENTO, CPF_CNPJ.
    """
    if credentials_path:
        client = _get_client_from_file(credentials_path)
    elif credentials_info:
        client = _get_client_from_dict(credentials_info)
    else:
        raise ValueError("Forneça credentials_path ou credentials_info.")

    spreadsheet = client.open_by_key(sheet_id)
    worksheet = spreadsheet.worksheet(SHEET_NAME)

    last_row = worksheet.row_count
    all_rows = worksheet.get(f"A1:N{last_row}", value_render_option="FORMATTED_VALUE")

    if not all_rows:
        return []

    result = []
    for row in all_rows[1:]:  # pula o cabeçalho
        if len(row) <= COLUMNS["N"]:
            row += [""] * (COLUMNS["N"] + 1 - len(row))

        result.append({
            "ID":                  row[COLUMNS["A"]],
            "STATUS":              row[COLUMNS["B"]],
            "ANALISAR_TOMBAMENTO": row[COLUMNS["F"]],
            "CPF_CNPJ":            row[COLUMNS["N"]],
        })

    return result


def get_worksheet(sheet_id: str, credentials_path: str = None, credentials_info: dict = None):
    """Retorna o objeto worksheet para leitura/escrita."""
    if credentials_path:
        client = _get_client_from_file(credentials_path)
    elif credentials_info:
        client = _get_client_from_dict(credentials_info)
    else:
        raise ValueError("Forneça credentials_path ou credentials_info.")

    spreadsheet = client.open_by_key(sheet_id)
    return spreadsheet.worksheet(SHEET_NAME)
