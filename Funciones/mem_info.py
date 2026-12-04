"""
Diagnóstico de memoria del proceso (OOM en Render).

Patrón tomado de rutas/banco.py (_mem_info, fix OOM de 2026-08-04): lee
VmRSS/VmPeak de /proc/self/status (memoria residente real y pico). Si no está
disponible (p.ej. Windows local), cae a resource.getrusage.

Se usa en el tick de sync_v3 y en el ciclo de vida de la sesión del bot de
Siscore para que una futura caída por memoria quede explicada en el propio log
(el OOM kill del kernel no deja traceback).
"""
import logging

logger = logging.getLogger(__name__)


def mem_info() -> str:
    """Cadena lista para loguear: 'RSS=1234 MB, pico=1500 MB'."""
    try:
        rss = peak = None
        with open("/proc/self/status") as f:
            for line in f:
                if line.startswith("VmRSS:"):
                    rss = int(line.split()[1]) // 1024  # KB -> MB
                elif line.startswith("VmPeak:"):
                    peak = int(line.split()[1]) // 1024
        if rss is not None:
            return f"RSS={rss} MB" + (f", pico={peak} MB" if peak else "")
    except Exception:
        pass
    try:
        import resource
        kb = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss  # KB en Linux
        return f"ru_maxrss={kb // 1024} MB"
    except Exception:
        return "memoria n/d"
