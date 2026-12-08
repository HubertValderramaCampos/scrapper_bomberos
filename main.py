import time
import threading
from http.server import BaseHTTPRequestHandler, HTTPServer
from datetime import datetime, date, timedelta

from browser import iniciar_driver, login, nueva_session
from scrapers.estado_cia import scrape_estado_cia, turno_actual
from scrapers.partes_cia import scrape_partes_cia, dias_pendientes
from db import conn
from scrapers.asistencia_mensual import scrape_asistencia_mensual, mes_cargado
from scrapers.unidades_sgo import scrape_unidades_sgo, estado_actual as estado_unidades
import json

class _Health(BaseHTTPRequestHandler):
    def do_GET(self):
        # /unidades: estado en vivo de las unidades (lo consume Alerta 116, sin abrir otra sesión)
        datos = None
        if self.path.startswith("/unidades"):
            datos = estado_unidades()
        elif self.path.startswith("/turno"):
            # Quién está de turno en la compañía; solo se publica a esta PC (127.0.0.1)
            datos = turno_actual()
        if datos is not None:
            cuerpo = json.dumps(datos, ensure_ascii=False).encode("utf-8")
            self.send_response(200)
            self.send_header("Content-Type", "application/json; charset=utf-8")
            self.end_headers()
            self.wfile.write(cuerpo)
            return
        self.send_response(200)
        self.end_headers()
        self.wfile.write(b"ok")
    def log_message(self, *_):
        pass

threading.Thread(
    target=lambda: HTTPServer(("0.0.0.0", 8080), _Health).serve_forever(),
    daemon=True,
).start()

# Intervalos pensados para no cargar la PC: cada lectura abre páginas en Chromium.
INTERVALO_ESTADO = 5 * 60              # estado de la compañía
INTERVALO_PARTES = 15 * 60             # partes de hoy
INTERVALO_PARTES_PENDIENTES = 3 * 60 * 60  # días anteriores con partes aún en ATENDIENDO
INTERVALO_ASISTENCIA = 12 * 60 * 60    # mes anterior: días 1-5 y luego hasta que el portal lo publique
INTERVALO_UNIDADES = 2 * 60            # unidades en emergencia (5 páginas livianas, sin Chromium)
PAUSA_LOOP = 60

def iniciar_sesion():
    d = iniciar_driver()
    login(d)
    return d

driver = iniciar_sesion()

ultimo_estado = 0
ultimo_partes = 0
ultimo_pendientes = 0
ultimo_asistencia = 0
ultimo_unidades = 0

def _relogin():
    """Vuelve a iniciar sesión en el mismo navegador y devuelve una sesión HTTP nueva."""
    login(driver)
    return nueva_session(driver)

print(f"[{datetime.now():%H:%M:%S}] Loop iniciado — estado cada 5min | partes hoy cada 15min | pendientes cada 3h")
print(f"[{datetime.now():%H:%M:%S}] Para actualizar padrón de bomberos: python actualizar_bomberos.py")

while True:
    ahora = time.time()
    hoy = date.today()
    try:
        if ahora - ultimo_unidades >= INTERVALO_UNIDADES:
            scrape_unidades_sgo(nueva_session(driver), relogin=_relogin)
            ultimo_unidades = time.time()

        if ahora - ultimo_estado >= INTERVALO_ESTADO:
            scrape_estado_cia(nueva_session(driver), driver=driver)
            ultimo_estado = time.time()

        if ahora - ultimo_partes >= INTERVALO_PARTES:
            print(f"[{datetime.now():%H:%M:%S}] Actualizando partes CIA...")
            scrape_partes_cia(nueva_session(driver), driver=driver, dias=[hoy])
            ultimo_partes = time.time()

        # Ayer + días con partes abiertos: rara vez cambian, basta cada 3h.
        if ahora - ultimo_pendientes >= INTERVALO_PARTES_PENDIENTES:
            cur = conn.cursor()
            dias = dias_pendientes(cur, hoy)
            cur.close()
            if dias:
                print(f"[{datetime.now():%H:%M:%S}] Revisando partes pendientes: {', '.join(f'{d:%d/%m}' for d in dias)}")
                scrape_partes_cia(nueva_session(driver), driver=driver, dias=dias)
            ultimo_pendientes = time.time()

        # Asistencia: el mes en curso siempre responde "Mes no cerrado", así que
        # solo se pide el mes anterior. El portal lo publica recién al cerrarlo,
        # y eso puede pasar después del día 5 (octubre 2026 nunca se cargó por
        # eso): se baja los días 1-5 aunque ya exista (por si el cierre corrigió
        # cifras) y, pasado el 5, mientras todavía no tenga datos.
        if ahora - ultimo_asistencia >= INTERVALO_ASISTENCIA:
            mes_anterior = hoy.replace(day=1) - timedelta(days=1)
            if hoy.day <= 5 or not mes_cargado(mes_anterior.month, mes_anterior.year):
                print(f"[{datetime.now():%H:%M:%S}] Actualizando asistencia {mes_anterior.month:02d}/{mes_anterior.year}...")
                scrape_asistencia_mensual(driver, mes_anterior.month, mes_anterior.year)
            ultimo_asistencia = time.time()

    except Exception as e:
        print(f"[{datetime.now():%H:%M:%S}] ERROR crítico: {e}")
        print(f"[{datetime.now():%H:%M:%S}] Reiniciando driver...")
        try:
            driver.quit()
        except Exception:
            pass
        time.sleep(10)
        driver = iniciar_sesion()

    time.sleep(PAUSA_LOOP)
