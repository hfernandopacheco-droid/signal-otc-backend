"""
=============================================================================
BACKEND OTC INDEPENDIENTE (COMPATIBLE CON FORMATO DE VELAS TIPO TWELVE DATA)
=============================================================================
Este archivo es un servidor backend hecho en Python con Flask.
Su único trabajo es entregar velas limpias (OHLC) para pares OTC en formato JSON,
para que el frontend (alojado en Vercel) pueda consultarlas y ejecutar su propio
motor de señales.

IMPORTANTE:
- NO usa claves de Twelve Data, Finnhub ni Binance.
- NO calcula indicadores ni señales (RSI, Bollinger, ADX, MACD, SuperTrend).
- NO usa base de datos: guarda todo en memoria usando diccionarios de Python.
- Funciona en tu computador con:  python backend.py
- Funciona en Render con:         gunicorn backend:app
=============================================================================
"""

import os
import random
import threading
import time
from collections import deque

from flask import Flask, jsonify, request
from flask_cors import CORS


# =============================================================================
# 1. CONFIGURACIÓN PRINCIPAL (AQUÍ PUEDES AGREGAR MÁS PARES EN EL FUTURO)
# =============================================================================

# Lista oficial de pares OTC soportados.
# Para agregar nuevos pares de Exnova más adelante, SOLO agrega el nombre aquí
# (por ejemplo: "USDCAD_OTC", "EURJPY_OTC") sin tocar el resto del código.
PARES_OTC = [
    "EURUSD_OTC",
    "GBPUSD_OTC",
    "USDJPY_OTC",
    "AUDUSD_OTC",
    "EURGBP_OTC",
]

# Intervalos soportados y su duración en segundos.
INTERVALOS_SEGUNDOS = {
    "1min": 60,
    "5min": 300,
    "15min": 900,
}

# Cantidad exacta de velas cerradas que siempre se devuelven en "candles".
CANTIDAD_VELAS_CERRADAS = 60

# Variable de control para activar la conexión real con Exnova en la Fase 2.
# En Fase 1 se mantiene en False para usar el generador simulado OTC.
USE_REAL_EXNOVA = False

# Credenciales de Exnova leídas SOLO desde variables de entorno (Render o PC).
# Nunca escribas tu correo ni contraseña directamente en este archivo.
EXNOVA_EMAIL = os.environ.get("EXNOVA_EMAIL", "")
EXNOVA_PASSWORD = os.environ.get("EXNOVA_PASSWORD", "")

# Puerto del servidor: usa el puerto que asigne Render, o 5000 en tu computador.
PORT = int(os.environ.get("PORT", 5000))

# Orígenes permitidos por CORS (tu frontend en Vercel y pruebas locales en tu PC).
ORIGENES_PERMITIDOS = [
    "https://signal-world-quant-hfp26.vercel.app",
    "http://localhost:5000",
    "http://127.0.0.1:5000",
]


# =============================================================================
# 2. PRECIOS BASE DE REFERENCIA PARA LA SIMULACIÓN OTC (FASE 1)
# =============================================================================

# Precios de referencia realistas para los pares iniciales.
# Si agregas un par nuevo a PARES_OTC que no esté aquí, el código le asigna
# automáticamente un precio base y decimales adecuados sin dar error.
PRECIOS_BASE_REFERENCIA = {
    "EURUSD_OTC": 1.08500,
    "GBPUSD_OTC": 1.27000,
    "USDJPY_OTC": 154.500,
    "AUDUSD_OTC": 0.65500,
    "EURGBP_OTC": 0.85400,
}


def obtener_config_par(symbol: str) -> tuple[float, int, float]:
    """
    Devuelve (precio_base, decimales, volatilidad_por_tick) para cualquier par
    incluido en PARES_OTC. Así puedes añadir pares nuevos sin tocar el código.
    """
    es_yen = "JPY" in symbol.upper()
    decimales = 3 if es_yen else 5

    if symbol in PRECIOS_BASE_REFERENCIA:
        precio_base = PRECIOS_BASE_REFERENCIA[symbol]
    else:
        # Precio base automático para cualquier par futuro agregado a PARES_OTC
        precio_base = 150.000 if es_yen else 1.10000

    # Variación típica por segundo (realista para forex/OTC)
    volatilidad_tick = 0.012 if es_yen else 0.00008
    return precio_base, decimales, volatilidad_tick


# =============================================================================
# 3. ALMACENAMIENTO EN MEMORIA (SIN BASE DE DATOS)
# =============================================================================

# Diccionario en memoria con la estructura:
# memoria_velas[symbol][interval] = {
#     "candles": deque([...], maxlen=60),  # 60 velas cerradas
#     "live": { "t": ..., "o": ..., "h": ..., "l": ..., "c": ... }
# }
memoria_velas: dict = {}

# Último precio y timestamp de actualización por símbolo
estado_precio: dict = {}

# Candado para evitar conflictos cuando varios usuarios consultan al mismo
# tiempo mientras el hilo en segundo plano actualiza las velas cada segundo.
lock_memoria = threading.Lock()

# Bandera para asegurar que el motor en segundo plano se inicie una sola vez
motor_iniciado = False


def redondear_precio(valor: float, decimales: int) -> float:
    """Redondea el precio y garantiza que siempre sea número (float), nunca texto."""
    return float(round(valor, decimales))


def inicio_bloque(timestamp_seg: int, duracion_seg: int) -> int:
    """Calcula el timestamp exacto de apertura de una vela (ej. inicio del minuto)."""
    return int((timestamp_seg // duracion_seg) * duracion_seg)


def generar_siguiente_precio(
    precio_actual: float,
    precio_base: float,
    volatilidad: float,
    decimales: int,
    sesgo: float = 0.0,
) -> float:
    """
    Genera un movimiento pequeño y realista a partir del precio actual.
    Incluye una leve atracción hacia el precio base (reversión a la media)
    para que el precio simulado OTC nunca se dispare a valores irreales.
    """
    ruido = random.gauss(0.0, volatilidad)
    atraccion_base = (precio_base - precio_actual) * 0.002
    nuevo = precio_actual + ruido + atraccion_base + sesgo

    # Protegemos que el precio nunca sea cero ni negativo
    minimo_seguro = precio_base * 0.5
    if nuevo < minimo_seguro:
        nuevo = minimo_seguro

    return redondear_precio(nuevo, decimales)


def crear_vela(t: int, o: float, h: float, l: float, c: float) -> dict:
    """Construye una vela limpia en el formato exacto requerido."""
    return {
        "t": int(t),
        "o": float(o),
        "h": float(h),
        "l": float(l),
        "c": float(c),
    }


def inicializar_par_en_memoria(symbol: str, ahora: int) -> None:
    """
    Genera historial coherente de velas cerradas + vela live para 1min, 5min
    y 15min de un par OTC al arrancar el servidor.

    Generamos primero 900 minutos de historia en velas de 1 minuto (15 horas)
    y a partir de esa misma historia construimos 5min y 15min. Así los tres
    intervalos comparten exactamente el mismo precio actual y el mismo mercado.
    """
    precio_base, decimales, volatilidad_tick = obtener_config_par(symbol)

    # Necesitamos al menos 60 velas cerradas de 15min = 900 minutos + margen
    total_minutos = (CANTIDAD_VELAS_CERRADAS + 2) * 15
    minuto_actual = inicio_bloque(ahora, 60)
    primer_minuto = minuto_actual - (total_minutos * 60)

    # Volatilidad aproximada de una vela de 1 minuto (derivada del tick de 1 seg)
    volatilidad_minuto = volatilidad_tick * 3.5

    precio = precio_base
    velas_1m_generadas = []

    # Generamos pequeñas tendencias aleatorias para que las velas se vean reales
    sesgo_tendencia = 0.0

    for i in range(total_minutos):
        if i % 12 == 0:
            sesgo_tendencia = random.uniform(-volatilidad_minuto * 0.25, volatilidad_minuto * 0.25)

        t_vela = primer_minuto + (i * 60)
        apertura = precio

        # Simulamos 4 pasos internos por vela para crear mechas (high y low) realistas
        alto = apertura
        bajo = apertura
        p = apertura
        for _ in range(4):
            p = generar_siguiente_precio(
                p, precio_base, volatilidad_minuto * 0.5, decimales, sesgo_tendencia * 0.25
            )
            if p > alto:
                alto = p
            if p < bajo:
                bajo = p

        cierre = p
        precio = cierre
        velas_1m_generadas.append(crear_vela(t_vela, apertura, alto, bajo, cierre))

    # Precio actual inicial para arrancar la vela live
    precio_live = precio
    memoria_velas[symbol] = {}

    for intervalo, duracion in INTERVALOS_SEGUNDOS.items():
        t_live = inicio_bloque(ahora, duracion)

        # Agrupamos las velas de 1 minuto en bloques del intervalo solicitado
        bloques: dict[int, dict] = {}
        for v in velas_1m_generadas:
            t_bloque = inicio_bloque(v["t"], duracion)
            if t_bloque not in bloques:
                bloques[t_bloque] = crear_vela(t_bloque, v["o"], v["h"], v["l"], v["c"])
            else:
                b = bloques[t_bloque]
                b["h"] = max(b["h"], v["h"])
                b["l"] = min(b["l"], v["l"])
                b["c"] = v["c"]

        # Separamos velas cerradas (anteriores a t_live) y la vela actual (t_live)
        cerradas = [
            bloques[t_key]
            for t_key in sorted(bloques.keys())
            if t_key < t_live
        ]

        # Tomamos exactamente las últimas 60 velas cerradas
        ultimas_60 = cerradas[-CANTIDAD_VELAS_CERRADAS:]

        if t_live in bloques:
            vela_actual = bloques[t_live]
            vela_actual["c"] = precio_live
            vela_actual["h"] = max(vela_actual["h"], precio_live)
            vela_actual["l"] = min(vela_actual["l"], precio_live)
        else:
            vela_actual = crear_vela(t_live, precio_live, precio_live, precio_live, precio_live)

        memoria_velas[symbol][intervalo] = {
            "candles": deque(ultimas_60, maxlen=CANTIDAD_VELAS_CERRADAS),
            "live": vela_actual,
        }

    estado_precio[symbol] = {
        "price": float(precio_live),
        "t": int(ahora),
    }


def aplicar_tick_a_memoria(symbol: str, nuevo_precio: float, ahora: int) -> None:
    """
    Actualiza la vela live de 1min, 5min y 15min con un nuevo precio (tick).
    Si ya cambió el minuto (o bloque de 5m / 15m), cierra la vela live,
    la mueve al historial de 60 velas cerradas y abre una nueva vela live.

    Esta misma función servirá tanto para el simulador (Fase 1) como para
    los ticks reales que lleguen desde Exnova (Fase 2).
    """
    for intervalo, duracion in INTERVALOS_SEGUNDOS.items():
        datos = memoria_velas[symbol][intervalo]
        live = datos["live"]
        t_actual_bloque = inicio_bloque(ahora, duracion)

        if t_actual_bloque > live["t"]:
            # La vela anterior terminó: la guardamos como vela cerrada (máximo 60)
            datos["candles"].append(
                crear_vela(live["t"], live["o"], live["h"], live["l"], live["c"])
            )
            # Si pasaron varios bloques sin ticks, rellenamos con velas planas
            # para mantener continuidad temporal limpia
            siguiente_t = live["t"] + duracion
            precio_puente = live["c"]
            while siguiente_t < t_actual_bloque:
                datos["candles"].append(
                    crear_vela(
                        siguiente_t,
                        precio_puente,
                        precio_puente,
                        precio_puente,
                        precio_puente,
                    )
                )
                siguiente_t += duracion

            # Abrimos la nueva vela live usando el precio de cierre anterior como apertura
            apertura_nueva = precio_puente
            alto_nuevo = max(apertura_nueva, nuevo_precio)
            bajo_nuevo = min(apertura_nueva, nuevo_precio)
            datos["live"] = crear_vela(
                t_actual_bloque,
                apertura_nueva,
                alto_nuevo,
                bajo_nuevo,
                nuevo_precio,
            )
        else:
            # Seguimos dentro de la misma vela: actualizamos máximo, mínimo y cierre
            live["c"] = float(nuevo_precio)
            if nuevo_precio > live["h"]:
                live["h"] = float(nuevo_precio)
            if nuevo_precio < live["l"]:
                live["l"] = float(nuevo_precio)

    estado_precio[symbol] = {
        "price": float(nuevo_precio),
        "t": int(ahora),
    }


# =============================================================================
# 4. MOTOR DE ACTUALIZACIÓN CADA SEGUNDO (FASE 1 SIMULADOR / ESPACIO FASE 2)
# =============================================================================

def conectar_exnova():
    """
    Espacio reservado para la Fase 2.
    Aquí conectaremos el WebSocket real de Exnova usando EXNOVA_EMAIL y
    EXNOVA_PASSWORD, y cada tick recibido llamará a aplicar_tick_a_memoria().
    """
    # // TODO FASE 2: CONECTAR EXNOVA REAL
    pass


def bucle_simulador_otc() -> None:
    """
    Hilo en segundo plano que actualiza todos los pares OTC cada 1 segundo.
    En Fase 1 genera variaciones pequeñas realistas.
    En Fase 2, al activar USE_REAL_EXNOVA = True, usará conectar_exnova().
    """
    # // TODO FASE 2: CONECTAR EXNOVA REAL
    if USE_REAL_EXNOVA:
        conectar_exnova()
        return

    while True:
        time.sleep(1)
        ahora = int(time.time())

        with lock_memoria:
            for symbol in PARES_OTC:
                if symbol not in memoria_velas:
                    inicializar_par_en_memoria(symbol, ahora)
                    continue

                precio_base, decimales, volatilidad_tick = obtener_config_par(symbol)
                precio_actual = estado_precio[symbol]["price"]
                nuevo_precio = generar_siguiente_precio(
                    precio_actual,
                    precio_base,
                    volatilidad_tick,
                    decimales,
                )
                aplicar_tick_a_memoria(symbol, nuevo_precio, ahora)


def iniciar_motor_otc() -> None:
    """
    Inicializa los datos en memoria y arranca el hilo actualizador de 1 segundo.
    Se ejecuta automáticamente tanto con 'python backend.py' como con 'gunicorn backend:app'.
    """
    global motor_iniciado

    with lock_memoria:
        if motor_iniciado:
            return

        ahora = int(time.time())
        for symbol in PARES_OTC:
            inicializar_par_en_memoria(symbol, ahora)

        hilo = threading.Thread(target=bucle_simulador_otc, daemon=True)
        hilo.start()
        motor_iniciado = True


# =============================================================================
# 5. APLICACIÓN FLASK, CORS Y ENDPOINTS HTTP
# =============================================================================

app = Flask(__name__)

# Configuramos CORS para que tu web en Vercel y tu PC puedan consultar el backend
CORS(
    app,
    resources={
        r"/api/*": {"origins": ORIGENES_PERMITIDOS},
        r"/health": {"origins": ORIGENES_PERMITIDOS},
    },
)

# Arrancamos el motor apenas carga el archivo (necesario para Gunicorn en Render)
iniciar_motor_otc()


@app.route("/health", methods=["GET"])
def health():
    """Endpoint de salud para que Render verifique que el backend está activo."""
    return jsonify({"status": "ok"}), 200


@app.route("/api/otc/candles", methods=["GET"])
def obtener_velas_otc():
    """
    Devuelve exactamente 60 velas cerradas + 1 vela live actual para el símbolo
    e intervalo solicitados.

    Ejemplo:
    GET /api/otc/candles?symbol=EURUSD_OTC&interval=1min
    """
    symbol = (request.args.get("symbol") or "").strip().upper()
    interval = (request.args.get("interval") or "1min").strip().lower()

    # Validamos que el símbolo exista en nuestra lista PARES_OTC
    if symbol not in PARES_OTC:
        return jsonify({"error": "symbol no soportado"}), 400

    # Validamos que el intervalo sea 1min, 5min o 15min
    if interval not in INTERVALOS_SEGUNDOS:
        return jsonify({"error": "intervalo no soportado"}), 400

    with lock_memoria:
        datos = memoria_velas[symbol][interval]
        velas_cerradas = [dict(v) for v in datos["candles"]]
        vela_live = dict(datos["live"])
        updated_at = int(estado_precio[symbol]["t"])

    # Formato obligatorio garantizado: price siempre igual a live.c
    respuesta = {
        "symbol": symbol,
        "interval": interval,
        "candles": velas_cerradas,
        "live": vela_live,
        "price": float(vela_live["c"]),
        "source": "otc-backend",
        "updatedAt": updated_at,
    }
    return jsonify(respuesta), 200


@app.route("/api/otc/price", methods=["GET"])
def obtener_precio_otc():
    """
    Devuelve únicamente el precio actual del par OTC solicitado.

    Ejemplo:
    GET /api/otc/price?symbol=EURUSD_OTC
    """
    symbol = (request.args.get("symbol") or "").strip().upper()

    if symbol not in PARES_OTC:
        return jsonify({"error": "symbol no soportado"}), 400

    with lock_memoria:
        live_c = float(memoria_velas[symbol]["1min"]["live"]["c"])
        timestamp_actual = int(estado_precio[symbol]["t"])

    return jsonify({
        "symbol": symbol,
        "price": live_c,
        "t": timestamp_actual,
    }), 200


@app.errorhandler(404)
def ruta_no_encontrada(_error):
    """Respuesta JSON limpia si alguien consulta una ruta que no existe."""
    return jsonify({"error": "ruta no encontrada"}), 404


@app.errorhandler(500)
def error_interno(_error):
    """Respuesta JSON limpia ante cualquier error interno sin exponer detalles."""
    return jsonify({"error": "error interno del servidor"}), 500


# =============================================================================
# 6. ARRANQUE LOCAL EN TU COMPUTADOR WINDOWS
# =============================================================================

if __name__ == "__main__":
    # En tu PC se ejecuta con: python backend.py
    # En Render Gunicorn ignora este bloque y carga directamente "backend:app"
    app.run(host="0.0.0.0", port=PORT, debug=False)
