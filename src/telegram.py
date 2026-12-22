"""
telegram.py — Envío de mensajes por Telegram.
"""
import os
import time

import requests

# Espera (segundos) antes de cada intento y timeout de cada uno
_ESPERAS = (0, 5, 15, 30)
_TIMEOUTS = (20, 35, 60, 60)


def send_telegram(text: str, parse_mode: str | None = None) -> None:
    """
    Envía un mensaje al chat configurado vía variables de entorno.

    Variables requeridas:
        TELEGRAM_BOT_TOKEN
        TELEGRAM_CHAT_ID

    Lanza RuntimeError si faltan variables o la petición falla.
    Reintenta en el momento ante timeouts y errores de conexión (incluido DNS).
    """
    token = os.getenv("TELEGRAM_BOT_TOKEN", "").strip()
    chat_id = os.getenv("TELEGRAM_CHAT_ID", "").strip()

    if not token or not chat_id:
        raise RuntimeError(
            "Faltan variables de entorno: TELEGRAM_BOT_TOKEN y/o TELEGRAM_CHAT_ID"
        )

    payload: dict = {"chat_id": chat_id, "text": text}
    if parse_mode:
        payload["parse_mode"] = parse_mode

    url = f"https://api.telegram.org/bot{token}/sendMessage"

    last_err = None
    total = len(_ESPERAS)
    for intento, (espera, timeout) in enumerate(zip(_ESPERAS, _TIMEOUTS), start=1):
        if espera:
            time.sleep(espera)
        try:
            resp = requests.post(url, json=payload, timeout=timeout)
            resp.raise_for_status()
            return
        except (requests.exceptions.ConnectionError, requests.exceptions.Timeout) as e:
            last_err = str(e).replace(token, "***")
            print(f"[WARN] Telegram intento {intento}/{total} falló: {type(e).__name__}")
        except requests.exceptions.RequestException as e:
            raise RuntimeError(f"Error enviando Telegram: {str(e).replace(token, '***')}") from e

    raise RuntimeError(f"Telegram falló tras {total} intentos: {last_err}")
