"""
realtime.py — cola en memoria para Server-Sent Events por usuario.
No requiere Redis ni dependencias extra.
"""
import queue
import threading
import time

_lock   = threading.Lock()
_colas  = {}   # { uid: [queue.Queue, ...] }

# Timestamp del último uso de cada cola
_ultima_actividad = {}   # { id(q): float }

_ORPHAN_TIMEOUT = 300   # 5 min sin actividad → cola huérfana


def suscribir(uid):
    """Crea y registra una nueva cola para este uid. Devuelve la cola."""
    q = queue.Queue(maxsize=50)
    with _lock:
        _colas.setdefault(uid, []).append(q)
        _ultima_actividad[id(q)] = time.monotonic()
    return q


def desuscribir(uid, q):
    """Elimina la cola cuando el cliente se desconecta."""
    with _lock:
        lst = _colas.get(uid, [])
        if q in lst:
            lst.remove(q)
        _ultima_actividad.pop(id(q), None)
        if not lst:
            _colas.pop(uid, None)


def emitir(uid, evento, datos):
    """
    Empuja un evento SSE a todas las colas del usuario.
    Llamar SOLO después de con.commit() en el request que genera el evento.
    """
    import json
    msg = f"event: {evento}\ndata: {json.dumps(datos)}\n\n"
    ahora = time.monotonic()
    with _lock:
        for q in list(_colas.get(uid, [])):
            _ultima_actividad[id(q)] = ahora
            try:
                q.put_nowait(msg)
            except queue.Full:
                pass   # cliente lento — se descarta, no bloquea


def emitir_varios(uids, evento, datos):
    """Emite el mismo evento a múltiples usuarios."""
    for uid in uids:
        emitir(uid, evento, datos)


def limpiar_huerfanas():
    """
    Elimina colas que llevan más de _ORPHAN_TIMEOUT segundos sin actividad.
    Llamar periódicamente (p.e. desde un hilo de fondo o antes de cada emit).
    """
    limite = time.monotonic() - _ORPHAN_TIMEOUT
    with _lock:
        for uid in list(_colas.keys()):
            activas = [q for q in _colas[uid]
                       if _ultima_actividad.get(id(q), 0) > limite]
            huerfanas = [q for q in _colas[uid] if q not in activas]
            for q in huerfanas:
                _ultima_actividad.pop(id(q), None)
            if activas:
                _colas[uid] = activas
            else:
                del _colas[uid]


# ── Hilo de fondo que limpia cada 5 minutos ──────────────────────────────────
def _iniciar_limpieza():
    def _loop():
        while True:
            time.sleep(_ORPHAN_TIMEOUT)
            try:
                limpiar_huerfanas()
            except Exception:
                pass
    t = threading.Thread(target=_loop, daemon=True, name="realtime-gc")
    t.start()

_iniciar_limpieza()
