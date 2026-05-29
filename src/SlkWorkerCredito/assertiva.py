"""Cliente da API Assertiva para consultas de Score e Localize."""

import re
import requests


def get_token(token_url: str, client_id: str, client_secret: str) -> str:
    """Gera access token via client_credentials."""
    # Tenta form-urlencoded (padrao OAuth2)
    resp = requests.post(
        token_url,
        data={
            "grant_type": "client_credentials",
            "client_id": client_id,
            "client_secret": client_secret,
        },
        timeout=30,
    )
    if not resp.ok:
        print(f"Token error (form) {resp.status_code}: {resp.text}")
        # Fallback: tenta Basic Auth
        print("Tentando com Basic Auth...")
        import base64
        credentials = base64.b64encode(f"{client_id}:{client_secret}".encode()).decode()
        resp = requests.post(
            token_url,
            data={"grant_type": "client_credentials"},
            headers={"Authorization": f"Basic {credentials}"},
            timeout=30,
        )
        if not resp.ok:
            print(f"Token error (basic) {resp.status_code}: {resp.text}")
    resp.raise_for_status()
    return resp.json()["access_token"]


def _headers(token: str) -> dict:
    return {"Authorization": f"Bearer {token}"}


def _clean_doc(doc: str) -> str:
    """Remove pontuacao de CPF/CNPJ e restaura zero a esquerda perdido por formatacao numerica."""
    digits = re.sub(r"\D", "", doc)
    if len(digits) == 10:   # CPF sem zero inicial (ex: Google Sheets armazenou como numero)
        digits = digits.zfill(11)
    elif len(digits) == 13:  # CNPJ sem zero inicial
        digits = digits.zfill(14)
    return digits


def is_cnpj(doc: str) -> bool:
    return len(_clean_doc(doc)) == 14


def is_cpf(doc: str) -> bool:
    return len(_clean_doc(doc)) == 11


# --------------- Score ---------------

def score_pj(token: str, cnpj: str) -> dict:
    cnpj = _clean_doc(cnpj)
    url = f"https://api.assertivasolucoes.com.br/score/v3/pj/credito/{cnpj}?idFinalidade=2"
    resp = requests.get(url, headers=_headers(token), timeout=30)
    resp.raise_for_status()
    return resp.json()


def score_pf(token: str, cpf: str) -> dict:
    cpf = _clean_doc(cpf)
    url = f"https://api.assertivasolucoes.com.br/score/v3/pf/credito/{cpf}?idFinalidade=2"
    resp = requests.get(url, headers=_headers(token), timeout=30)
    resp.raise_for_status()
    return resp.json()


# --------------- Localize ---------------

def localize_pj(token: str, cnpj: str) -> dict:
    cnpj = _clean_doc(cnpj)
    url = f"https://api.assertivasolucoes.com.br/localize/v3/cnpj?cnpj={cnpj}&idFinalidade=1"
    resp = requests.get(url, headers=_headers(token), timeout=30)
    resp.raise_for_status()
    return resp.json()


def localize_pf(token: str, cpf: str) -> dict:
    cpf = _clean_doc(cpf)
    url = f"https://api.assertivasolucoes.com.br/localize/v3/cpf?cpf={cpf}&idFinalidade=1"
    resp = requests.get(url, headers=_headers(token), timeout=30)
    resp.raise_for_status()
    return resp.json()
