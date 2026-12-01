"""Ventanas horarias, con y sin cruce de medianoche.

El caso que motivó el módulo: la consulta `tNkrYxmZ` (abril de 2026) pidió 31
días con la ventana `01:01-00:00`. El estimador la interpretaba envolviendo
—`config.py`— pero la recuperación comparaba `inicio <= hhmm <= fin`, que para
esa ventana no es cierto nunca. La consulta terminó en `completado` con cero
archivos y el usuario no recibió aviso.
"""
import pytest

import horarios


# --- lectura de la ventana ---------------------------------------------------

@pytest.mark.parametrize("texto, esperado", [
    ("00:00-23:59", (0, 1439, False)),
    ("08:30-12:00", (510, 720, False)),
    ("14:30", (870, 870, False)),          # instante
    ("22:00-02:00", (1320, 120, True)),    # cruza
    ("01:01-00:00", (61, 0, True)),        # la de producción
    ("0830-1200", (510, 720, False)),      # sin dos puntos
])
def test_parsear(texto, esperado):
    assert horarios.parsear(texto) == esperado


@pytest.mark.parametrize("texto", ["", "24:00-01:00", "08:70", "ocho", "1-2-3", "8:0:0"])
def test_parsear_rechaza_basura(texto):
    with pytest.raises(ValueError):
        horarios.parsear(texto)


# --- pertenencia -------------------------------------------------------------

def test_ventana_normal():
    assert horarios.contiene("08:00-12:00", 8 * 60)        # extremo inicial
    assert horarios.contiene("08:00-12:00", 10 * 60)
    assert horarios.contiene("08:00-12:00", 12 * 60)       # extremo final
    assert not horarios.contiene("08:00-12:00", 7 * 60 + 59)
    assert not horarios.contiene("08:00-12:00", 12 * 60 + 1)


def test_ventana_que_cruza_medianoche():
    v = "22:00-02:00"
    assert horarios.contiene(v, 22 * 60)                   # extremo inicial
    assert horarios.contiene(v, 23 * 60 + 59)              # antes de medianoche
    assert horarios.contiene(v, 0)                         # medianoche
    assert horarios.contiene(v, 2 * 60)                    # extremo final
    assert not horarios.contiene(v, 2 * 60 + 1)            # justo después
    assert not horarios.contiene(v, 12 * 60)               # el hueco de en medio


def test_ventana_de_produccion_cubre_casi_todo_el_dia():
    """`01:01-00:00` deja fuera un solo minuto, no el día entero."""
    dentro = [m for m in range(horarios.MINUTOS_DIA)
              if horarios.contiene("01:01-00:00", m)]
    assert len(dentro) == horarios.MINUTOS_DIA - 60
    assert 0 in dentro and 61 in dentro
    assert 60 not in dentro            # 01:00, el minuto anterior al inicio


def test_instante_solo_se_contiene_a_si_mismo():
    assert horarios.contiene("14:30", 870)
    assert not horarios.contiene("14:30", 871)


def test_alguna_contiene_omite_las_ilegibles():
    assert horarios.alguna_contiene(["basura", "22:00-02:00"], 0)
    assert not horarios.alguna_contiene(["basura"], 0)


# --- horas cubiertas, para los prefijos de S3 --------------------------------

def test_horas_cubiertas_normal():
    assert horarios.horas_cubiertas("08:30-11:35") == [8, 9, 10, 11]


def test_horas_cubiertas_con_cruce_no_queda_vacio():
    """El bug de S3: `range(22, 3)` no listaba ningún prefijo."""
    assert horarios.horas_cubiertas("22:00-02:00") == [22, 23, 0, 1, 2]
    assert horarios.horas_cubiertas("01:01-00:00") == list(range(1, 24)) + [0]


# --- duración ----------------------------------------------------------------

def test_duracion_normal():
    assert horarios.duracion_horas("08:00-12:00") == 4.0
    assert horarios.duracion_horas("14:30") == 0.0


def test_duracion_con_cruce_no_es_negativa():
    """`total_horas` guardaba -1.02 h para la ventana de producción."""
    assert horarios.duracion_horas("22:00-02:00") == 4.0
    assert horarios.duracion_minutos("01:01-00:00") == horarios.MINUTOS_DIA - 61
    assert horarios.duracion_horas("01:01-00:00") > 0


# --- el filtro de recuperación, extremo a extremo ----------------------------

def _nombre(hhmm):
    # Nombre de objeto de S3: el separador antes del sello es «_s»
    # (`_FILENAME_TIMESTAMP_RE` en recover.py). Los .tgz de Lustre usan «-s».
    return f"OR_ABI-L1b-RadC-M6C13_G16_s2022001{hhmm}000_e_c.nc"


def test_filtro_de_recuperacion_recupera_la_ventana_que_cruza():
    from recover import filter_files_by_time
    archivos = [_nombre("2300"), _nombre("0100"), _nombre("1200")]
    dentro = filter_files_by_time(archivos, "2022001", ["22:00-02:00"])
    assert set(dentro) == {_nombre("2300"), _nombre("0100")}


def test_filtro_de_recuperacion_sin_cruce_no_cambia():
    from recover import filter_files_by_time
    archivos = [_nombre("0900"), _nombre("1300")]
    assert filter_files_by_time(archivos, "2022001", ["08:00-12:00"]) == [_nombre("0900")]


def test_filtro_ignora_otro_dia():
    from recover import filter_files_by_time
    assert filter_files_by_time([_nombre("2300")], "2022002", ["22:00-02:00"]) == []


# --- un instante es «el escaneo más cercano» ---------------------------------
#
# oH2C94X2 (nov-2026) pidió CONUS a las `11:00`. CONUS escanea en los minutos
# que terminan en 1 y 6, así que el filtro exacto no encontró nada y la
# consulta terminó en `sin_datos`. Lo que quien escribe una hora suelta quiere
# es el escaneo más próximo.

def _nc(banda, hhmm, dia="2026290"):
    return f"OR_ABI-L1b-RadC-M6C{banda}_G19_s{dia}{hhmm}174_e{dia}{hhmm}559_c1.nc"


def _conus(*bandas, dia="2026290", horas=("1051", "1056", "1101", "1106", "1111")):
    return [_nc(b, h, dia) for b in bandas for h in horas]


def test_es_instante():
    assert horarios.es_instante("11:00")
    assert not horarios.es_instante("11:00-11:00")   # un rango de un minuto
    assert not horarios.es_instante("10:00-12:00")
    with pytest.raises(ValueError):
        horarios.es_instante("basura")


def test_instante_toma_el_escaneo_mas_cercano_por_banda():
    archivos = _conus("13", "02")
    elegidos = horarios.filtrar_nombres(archivos, "2026290", ["11:00"])
    assert sorted(elegidos) == sorted([_nc("13", "1101"), _nc("02", "1101")])


def test_instante_exacto_sigue_tomando_ese():
    archivos = _conus("13")
    assert horarios.filtrar_nombres(archivos, "2026290", ["11:06"]) == [_nc("13", "1106")]


def test_instante_con_escaneo_faltante_toma_el_siguiente_mas_cercano():
    archivos = _conus("13", horas=("1051", "1056", "1106", "1111"))   # sin 11:01
    assert horarios.filtrar_nombres(archivos, "2026290", ["11:00"]) == [_nc("13", "1056")]


def test_instante_cada_banda_por_su_lado():
    # A la C02 le falta el de las 11:01; la C13 lo tiene.
    archivos = [_nc("13", "1101"), _nc("13", "1056"), _nc("02", "1056"), _nc("02", "1106")]
    elegidos = horarios.filtrar_nombres(archivos, "2026290", ["11:00"])
    assert sorted(elegidos) == sorted([_nc("13", "1101"), _nc("02", "1056")])


def test_instante_con_empate_toma_el_posterior():
    # FD a las HH:05 queda a 5 min de HH:00 y de HH:10.
    fd = [f"OR_ABI-L1b-RadF-M6C13_G19_s2026290{h}205_e1_c1.nc" for h in ("1100", "1110")]
    assert horarios.filtrar_nombres(fd, "2026290", ["11:05"]) == [fd[1]]


def test_instante_no_va_mas_alla_de_la_tolerancia():
    lejos = _conus("13", horas=("1029", "1131"))     # a 31 min de las 11:00
    assert horarios.filtrar_nombres(lejos, "2026290", ["11:00"]) == []


def test_instante_no_sale_del_dia():
    ayer = [_nc("13", "2356", dia="2026289")]
    hoy = [_nc("13", "0011", dia="2026290")]
    assert horarios.filtrar_nombres(ayer + hoy, "2026290", ["00:00"]) == hoy


def test_instante_en_tgz_del_arbol_semanal():
    tgz = [f"ABI-L1b-RadC-M6_G19-s2026290{h}.tgz" for h in ("1056", "1101", "1106")]
    assert horarios.filtrar_nombres(tgz, "2026290", ["11:00"]) == [tgz[1]]


def test_rango_e_instante_juntos():
    archivos = _conus("13")
    elegidos = horarios.filtrar_nombres(archivos, "2026290", ["10:50-10:55", "11:08"])
    assert elegidos == [_nc("13", "1051"), _nc("13", "1106")]


def test_rango_de_un_minuto_sigue_siendo_exacto():
    assert horarios.filtrar_nombres(_conus("13"), "2026290", ["11:00-11:00"]) == []


def test_alcance_de_un_instante():
    assert horarios.alcance("11:00") == (630, 690, False)
    assert horarios.alcance("00:10") == (0, 40, False)           # recortado al día
    assert horarios.alcance("23:50") == (1400, 1439, False)
    assert horarios.alcance("10:00-12:00") == horarios.parsear("10:00-12:00")


def test_horas_cubiertas_de_un_instante_incluye_la_vecina():
    # S3 lista por hora: el más cercano a las 11:00 puede ser de las 10:56.
    assert horarios.horas_cubiertas("11:00") == [10, 11]
    assert horarios.horas_cubiertas("11:45") == [11, 12]
    assert horarios.horas_cubiertas("00:10") == [0]


def test_alcanza():
    assert horarios.alcanza("11:00", 11 * 60 + 1)
    assert horarios.alcanza("11:00", 10 * 60 + 56)
    assert not horarios.alcanza("11:00", 11 * 60 + 31)
    assert horarios.alcanza("10:00-12:00", 11 * 60)


def test_estimador_cuenta_un_archivo_por_banda_en_un_instante():
    from config import SatelliteConfigGOES
    base = {"nivel": "L1b", "dominio": "conus", "bandas": ["02", "13"]}
    estimar = SatelliteConfigGOES().estimate_file_count
    assert estimar({**base, "fechas": {"20261017": ["11:00"]}}) == 2
    assert estimar({**base, "fechas": {"20261017-20261019": ["11:00"]}}) == 6
    # Los rangos no cambian: 11:00-11:10 tiene 11:01 y 11:06.
    assert estimar({**base, "fechas": {"20261017": ["11:00-11:10"]}}) == 4


class _ListadoS3:
    """s3fs con sólo `ls`: un listado por prefijo de hora."""

    def __init__(self, por_hora):
        self.por_hora = por_hora
        self.listados = []

    def __call__(self, *a, **k):
        return self

    def ls(self, ruta):
        self.listados.append(ruta)
        hora = int(ruta.rstrip("/").rsplit("/", 1)[-1])
        return [f"{ruta}{n}" for n in self.por_hora.get(hora, [])]


def test_s3_elige_el_mas_cercano_entre_horas(monkeypatch):
    # El más cercano a las 11:58 está en el prefijo de la hora siguiente; si
    # cada hora eligiera por su lado bajarían dos.
    import logging
    from datetime import datetime, timezone
    import s3_recover

    nube = _ListadoS3({
        11: [_nc("13", "1151", dia="2026290"), _nc("13", "1156", dia="2026290")],
        12: [_nc("13", "1201", dia="2026290"), _nc("13", "1206", dia="2026290")],
    })
    monkeypatch.setattr(s3_recover.s3fs, "S3FileSystem", nube)
    s3 = s3_recover.S3RecoverFiles(logging.getLogger("t"), 1)
    q = {"satelite": "GOES-19", "sensor": "abi", "nivel": "L1b", "dominio": "conus",
         "bandas": ["13"], "productos": [], "fechas": {"2026290": ["11:58"]}}
    elegidos = s3.discover_files(q, datetime(2025, 4, 7, tzinfo=timezone.utc))
    assert list(elegidos) == [_nc("13", "1156", dia="2026290")]
    assert {r.rstrip("/").rsplit("/", 1)[-1] for r in nube.listados} == {"11", "12"}
