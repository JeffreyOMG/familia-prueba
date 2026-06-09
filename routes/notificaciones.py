from flask import Blueprint, session, jsonify, request, Response, stream_with_context
from database import get_db
import realtime
import queue

notif_bp = Blueprint("notificaciones", __name__)


# ── SSE stream ────────────────────────────────────────────────────────────────

@notif_bp.route("/stream")
def stream():
    """Conexión SSE permanente por usuario."""
    if "uid" not in session:
        return "", 401
    uid = session["uid"]
    q = realtime.suscribir(uid)

    def generate():
        # Enviar ping inicial
        yield ": conectado\n\n"
        try:
            while True:
                try:
                    msg = q.get(timeout=25)
                    yield msg
                except queue.Empty:
                    yield ": ping\n\n"   # keepalive cada 25 s
        except GeneratorExit:
            pass
        finally:
            realtime.desuscribir(uid, q)

    return Response(
        stream_with_context(generate()),
        mimetype="text/event-stream",
        headers={
            "Cache-Control": "no-cache",
            "X-Accel-Buffering": "no",   # para Nginx/Render
        }
    )


# ── API notificaciones ────────────────────────────────────────────────────────

@notif_bp.route("/api/notificaciones")
def get_notificaciones():
    if "uid" not in session:
        return jsonify({"ok": False}), 401
    uid = session["uid"]
    con = get_db()
    rows = con.execute("""
        SELECT n.id, n.tipo, n.leida, n.fecha, n.post_id,
               u.nombre AS actor_nombre, u.foto AS actor_foto, u.usuario AS actor_usuario
        FROM notificaciones n
        LEFT JOIN usuarios u ON u.id = n.actor_id
        WHERE n.usuario_id = %s
        ORDER BY n.fecha DESC
        LIMIT 30
    """, (uid,)).fetchall()
    notifs = [dict(r) for r in rows]
    no_leidas = sum(1 for n in notifs if not n["leida"])
    return jsonify({"ok": True, "notificaciones": notifs, "no_leidas": no_leidas})


@notif_bp.route("/api/notificaciones/marcar_leidas", methods=["POST"])
def marcar_leidas():
    if "uid" not in session:
        return jsonify({"ok": False}), 401
    uid = session["uid"]
    con = get_db()
    nid = request.json.get("id") if request.json else None
    if nid:
        con.execute("UPDATE notificaciones SET leida=TRUE WHERE id=%s AND usuario_id=%s", (nid, uid))
    else:
        con.execute("UPDATE notificaciones SET leida=TRUE WHERE usuario_id=%s", (uid,))
    con.commit()
    # Contar no leídas y empujar badge_sync a las otras pestañas del mismo usuario
    no_leidas = con.execute(
        "SELECT COUNT(*) FROM notificaciones WHERE usuario_id=%s AND leida=FALSE", (uid,)
    ).fetchone()[0]
    realtime.emitir(uid, "badge_sync", {"no_leidas": no_leidas})
    return jsonify({"ok": True})


# ── Helper para crear notificaciones desde otros módulos ──────────────────────

def crear_notificacion(con, usuario_id, tipo, actor_id, post_id=None):
    """
    Inserta una notificación en BD.
    Devuelve los datos del evento para que el LLAMADOR llame emitir_notificacion()
    DESPUÉS de hacer con.commit(), evitando que SSE llegue antes de la escritura.
    tipo: 'like' | 'comentario' | 'repost' | 'seguidor'
    """
    if usuario_id == actor_id:
        return None  # no notificar acciones propias

    actor = con.execute(
        "SELECT nombre, foto, usuario FROM usuarios WHERE id=%s", (actor_id,)
    ).fetchone()
    if not actor:
        return None

    con.execute(
        """INSERT INTO notificaciones(usuario_id, tipo, actor_id, post_id)
           VALUES(%s, %s, %s, %s)
           ON CONFLICT ON CONSTRAINT idx_notif_dedup
           DO UPDATE SET fecha = CURRENT_TIMESTAMP""",
        (usuario_id, tipo, actor_id, post_id)
    )

    iconos = {"like": "❤️", "comentario": "💬", "repost": "🔁", "seguidor": "👤"}
    textos = {
        "like":       f"{actor['nombre']} le dio like a tu publicación",
        "comentario": f"{actor['nombre']} comentó tu publicación",
        "repost":     f"{actor['nombre']} reposteó tu publicación",
        "seguidor":   f"{actor['nombre']} comenzó a seguirte",
    }

    # Devolver payload para emitir DESPUÉS del commit del llamador
    return {
        "uid":    usuario_id,
        "tipo":   tipo,
        "icono":  iconos.get(tipo, "🔔"),
        "texto":  textos.get(tipo, "Nueva actividad"),
        "actor_nombre": actor["nombre"],
        "actor_foto":   actor["foto"] or "",
        "actor_usuario": actor["usuario"] or "",
        "post_id": post_id,
    }


def emitir_notificacion(payload):
    """Empuja el evento SSE. Llamar SOLO después de con.commit()."""
    if payload:
        realtime.emitir(payload["uid"], "notificacion", {k: v for k, v in payload.items() if k != "uid"})
