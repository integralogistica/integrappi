# rutas/debug_network.py
from fastapi import APIRouter, Depends, HTTPException
from urllib.parse import urlsplit
import os
import requests

from rutas.baseusuarios import _requiere_admin_baseusuarios

ruta_debug_network = APIRouter(
    prefix="/debug",
    tags=["Debug"],
    # (2026-12-11, auditoría) Estos endpoints filtran configuración de red:
    # exigen JWT de baseusuarios con perfil ADMIN.
    dependencies=[Depends(_requiere_admin_baseusuarios)],
)


def _enmascarar_proxy(url: str) -> str | None:
    """(2026-12-11) Quita usuario:clave@ de una URL de proxy — antes
    /debug/ip devolvía VULCANO_PROXY_URL COMPLETA, credenciales incluidas."""
    if not url:
        return None
    try:
        partes = urlsplit(url)
        if partes.username:
            return f"{partes.scheme}://***:***@{partes.hostname}:{partes.port}"
        return url
    except Exception:
        return "***"


@ruta_debug_network.get("/ip")
def debug_ip():
    """
    Devuelve la IP de salida del servidor.

    - Si VULCANO_PROXY_URL está configurado, hace la request usando ESE proxy.
    - Si NO está configurado, fuerza a NO usar proxies del entorno (HTTP_PROXY/HTTPS_PROXY),
      para evitar errores tipo 403 Forbidden al tunelizar en Render.
    """
    proxy = os.getenv("VULCANO_PROXY_URL", "").strip()

    try:
        with requests.Session() as s:
            # Evita que requests use HTTP_PROXY/HTTPS_PROXY del entorno automáticamente
            s.trust_env = False

            if proxy:
                proxies = {"http": proxy, "https": proxy}
                resp = s.get("https://api.ipify.org?format=json", proxies=proxies, timeout=20)
            else:
                resp = s.get("https://api.ipify.org?format=json", timeout=20)

            resp.raise_for_status()
            data = resp.json()

        out_ip = (data.get("ip") or "").strip()
        if not out_ip:
            raise HTTPException(status_code=502, detail="No se pudo obtener la IP desde ipify.")

        return {
            "proxy_configured": bool(proxy),
            "proxy_url": _enmascarar_proxy(proxy),
            "out_ip": out_ip,
        }

    except requests.exceptions.ProxyError as e:
        raise HTTPException(
            status_code=502,
            detail=f"Error de proxy al consultar ipify. Detalle={str(e)}",
        )
    except requests.exceptions.RequestException as e:
        raise HTTPException(
            status_code=502,
            detail=f"Error de red al consultar ipify. Detalle={str(e)}",
        )


@ruta_debug_network.get("/env")
def debug_env():
    """
    Confirma si variables de entorno clave están seteadas (sin exponer secretos).
    (2026-12-11) Ya NO devuelve value_preview: los 4 primeros + 4 últimos
    caracteres de valores cortos (usuario, idname) los revelaban COMPLETOS.
    Solo set + longitud.
    """
    keys = [
        "HTTP_PROXY",
        "HTTPS_PROXY",
        "VULCANO_PROXY_URL",
        "VULCANO_HOST",
        "VULCANO_BASE_PATH",
        "VULCANO_LOGIN_PATH",
        "VULCANO_CUSTOMER_INDEX_PATH",
        "VULCANO_USERNAME",
        "VULCANO_IDNAME",
        "VULCANO_AGENCY",
        "VULCANO_PROJECT",
        "VULCANO_IS_GROUP",
    ]

    out = {}
    for k in keys:
        v = os.getenv(k)
        out[k] = {"set": v is not None, "longitud": len(v)} if v is not None else {"set": False}

    return out
