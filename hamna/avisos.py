"""
HAMNA Web — fuente de avisos (Ajustes → Voz → Fuente de avisos).

Un servidor publica una lista de avisos cortos, ya escritos para la voz, en JSON (contrato propuesto por XE1E,
versión 1):

  {"version": 1,
   "avisos": [{"id": "R3-2026-11-27T1405Z",            único; un aviso nuevo es un id que no se ha dicho
               "texto": "Aviso de clima espacial…",     lo que se dice (pasa por el diccionario de pronunciación)
               "vence": "2026-11-27T15:05:00Z",         UTC; pasado vence ya no sale
               "destino": "red",                        red (nodo y enlazados) | local (solo el radio); opcional
               "repetir": {"veces": 2, "cada_min": 60}  opcional: cuántas veces y cada cuánto (de fábrica, una vez)
             }]}

Una lista vacía (o un 204) es lo normal: no hay nada que decir. Campos de más se ignoran.

HAMNA consulta la dirección cada `avisos_cada_min` minutos (en un hilo aparte: una dirección lenta nunca retrasa
los eventos ni los anuncios). Cada aviso que toca se manda a la cola de los anuncios (anuncios.emisor), así que
espera a que el canal quede libre y nunca interrumpe un evento. Lo ya dicho se guarda en avisos_estado.json, en la
carpeta de datos: sobrevive un reinicio y se olvida cuando el aviso vence.

Seguridad: la misma que el texto desde una dirección (textourl.bajar_json): solo https, sin direcciones de la red
local, los dominios permitidos de Ajustes → Voz, 10 s y 64 KB. Solo un administrador pone la dirección.
"""
import datetime as dt
import json
import logging
import os
import threading
import time

from . import paths, settings, textourl

log = logging.getLogger("hamna.avisos")

CADA_MIN_RANGO = (1, 60)
VECES_MAX = 10
TEXTO_MAX = 2000
ID_MAX = 120

_lock = threading.Lock()
_info = {"ultimo": "", "resultado": "", "avisos": 0, "vigentes": 0}
_hilo = {"t": None, "ultima": 0.0}


def _ruta_estado():
    return paths.data_dir() / "avisos_estado.json"


def _cargar_estado():
    try:
        with open(str(_ruta_estado()), encoding="utf-8") as f:
            d = json.load(f)
        return d if isinstance(d, dict) else {}
    except (OSError, ValueError):
        return {}


def _guardar_estado(estado):
    tmp = str(_ruta_estado()) + ".tmp"
    try:
        with open(tmp, "w", encoding="utf-8") as f:
            json.dump(estado, f, ensure_ascii=False)
        os.replace(tmp, str(_ruta_estado()))
    except OSError as e:
        log.warning("No pude guardar el estado de los avisos: %s", e)


def _entero(v, defecto, a, b):
    try:
        n = int(float(v))
    except (TypeError, ValueError):
        return defecto
    return max(a, min(b, n))


def revisar_lista(datos, cfg, ahora=None):
    """Del JSON de la fuente a la lista de avisos válidos: [{id, texto, vence (datetime UTC), destino, veces, cada_min}]
    más los que se descartaron con su motivo. No dice nada; sirve también para «Probar la fuente»."""
    ahora = ahora or dt.datetime.utcnow()
    if not isinstance(datos, dict) or not isinstance(datos.get("avisos"), list):
        raise RuntimeError("No es una fuente de avisos: falta la lista «avisos»")
    destino_def = cfg.get("avisos_destino") if cfg.get("avisos_destino") in ("local", "red") else "red"
    buenos, malos = [], []
    for i, a in enumerate(datos["avisos"][:50], 1):
        if not isinstance(a, dict):
            malos.append({"n": i, "motivo": "no es un aviso"})
            continue
        aid = str(a.get("id") or "").strip()
        texto = textourl.limpiar(str(a.get("texto") or ""))
        vence = textourl._vence(str(a.get("vence") or ""))
        motivo = ("falta el id" if not aid else "id muy largo" if len(aid) > ID_MAX else
                  "falta el texto" if not texto else "texto muy largo" if len(texto) > TEXTO_MAX else
                  "falta «vence» o no se entiende" if vence is None else
                  "ya venció" if vence <= ahora else "")
        if motivo:
            malos.append({"n": i, "id": aid[:ID_MAX], "motivo": motivo})
            continue
        rep = a.get("repetir") if isinstance(a.get("repetir"), dict) else {}
        buenos.append({"id": aid, "texto": texto, "vence": vence,
                       "destino": a.get("destino") if a.get("destino") in ("local", "red") else destino_def,
                       "veces": _entero(rep.get("veces"), 1, 1, VECES_MAX),
                       "cada_min": _entero(rep.get("cada_min"), 30, 1, 1440)})
    return buenos, malos


def _decir(a, cfg):
    """Manda el aviso a la cola de los anuncios. True si entró."""
    from . import anuncios
    destino = "red" if cfg.get("sin_rf") else a["destino"]
    anuncios.emisor.start()
    return anuncios.emisor.encolar_audio({"clave": "aviso:" + a["id"], "nombre": "Aviso · " + a["id"][:60],
                                          "texto": a["texto"], "voz": None}, "aviso", destino)


def revisar(cfg=None, ahora=None, decir=_decir):
    """Una vuelta: baja la lista y manda a la cola lo que toca. Devuelve cuántos avisos salieron a la cola."""
    cfg = cfg or settings.load()
    ahora = ahora or dt.datetime.utcnow()
    url = (cfg.get("avisos_url") or "").strip()
    hora = time.strftime("%Y-%m-%d %H:%M")
    try:
        datos = textourl.bajar_json(url, cfg)
    except textourl.SinContenido:
        datos = {"avisos": []}
    except Exception as e:
        log.warning("Fuente de avisos: %s", e)
        with _lock:
            _info.update(ultimo=hora, resultado="error: {}".format(e)[:200])
        return 0
    buenos, malos = revisar_lista(datos, cfg, ahora)
    for m in malos:
        log.info("Fuente de avisos: descarto el aviso %s (%s)", m.get("id") or m["n"], m["motivo"])
    estado = _cargar_estado()
    ts = time.time()
    salieron = 0
    for a in buenos:
        e = estado.get(a["id"]) or {"veces": 0, "ultimo": 0}
        if e["veces"] >= a["veces"] or (e["veces"] and ts - e["ultimo"] < a["cada_min"] * 60):
            continue
        if decir(a, cfg):
            e = {"veces": e["veces"] + 1, "ultimo": ts, "vence": a["vence"].strftime("%Y-%m-%dT%H:%M:%SZ")}
            estado[a["id"]] = e
            salieron += 1
            log.info("Fuente de avisos: «%s» a la cola (%d de %d)", a["id"], e["veces"], a["veces"])
    # Se olvida lo que ya venció (con una hora de margen)
    limite = (ahora - dt.timedelta(hours=1)).strftime("%Y-%m-%dT%H:%M:%SZ")
    estado = {k: v for k, v in estado.items() if (v.get("vence") or "") > limite}
    _guardar_estado(estado)
    with _lock:
        _info.update(ultimo=hora, avisos=salieron, vigentes=len(buenos),
                     resultado="ok · {} vigente{}{}".format(len(buenos), "" if len(buenos) == 1 else "s",
                                                           " · {} descartado{}".format(len(malos), "" if len(malos) == 1 else "s")
                                                           if malos else ""))
    return salieron


def tick(now=None):
    """Lo llama el programador cada pocos segundos: si toca, revisa la fuente en un hilo aparte."""
    cfg = settings.load()
    if not cfg.get("avisos_on") or not (cfg.get("avisos_url") or "").strip():
        return
    cada = _entero(cfg.get("avisos_cada_min"), 5, *CADA_MIN_RANGO) * 60
    t = time.time()
    if t - _hilo["ultima"] < cada or (_hilo["t"] and _hilo["t"].is_alive()):
        return
    _hilo["ultima"] = t
    _hilo["t"] = threading.Thread(target=_vuelta, args=(cfg,), daemon=True, name="hamna-avisos")
    _hilo["t"].start()


def _vuelta(cfg):
    try:
        revisar(cfg)
    except Exception:
        log.exception("Error al revisar la fuente de avisos")


def probar(url, cfg):
    """Para «Probar la fuente»: baja la lista y dice qué haría, sin decir nada al aire."""
    cfg = dict(cfg, avisos_url=url)
    try:
        datos = textourl.bajar_json(url, cfg)
    except textourl.SinContenido as e:
        return {"estado": "vacio", "nota": str(e), "avisos": [], "descartados": []}
    buenos, malos = revisar_lista(datos, cfg)
    estado = _cargar_estado()
    return {"estado": "ok", "nota": "{} aviso{} vigente{}".format(len(buenos), "" if len(buenos) == 1 else "s",
                                                                  "" if len(buenos) == 1 else "s"),
            "avisos": [{"id": a["id"], "texto": a["texto"], "vence": a["vence"].strftime("%Y-%m-%d %H:%M") + " UTC",
                        "destino": a["destino"], "veces": a["veces"], "cada_min": a["cada_min"],
                        "dichos": (estado.get(a["id"]) or {}).get("veces", 0)} for a in buenos],
            "descartados": malos}


def info():
    with _lock:
        return dict(_info)

