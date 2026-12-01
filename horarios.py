"""Interpretación de las ventanas horarias de una consulta.

Una ventana se escribe `HH:MM-HH:MM`, o `HH:MM` a secas para un instante.

Un **rango** es un filtro exacto: entra todo archivo cuyo inicio caiga dentro,
extremos incluidos. Un **instante** no: significa «el escaneo más cercano a esa
hora», un archivo por banda o producto. El satélite no escanea en minutos
redondos (CONUS empieza en los minutos que terminan en 1 y 6), así que tomado
literalmente `11:00` en CONUS no encontraba nada —oH2C94X2, nov-2026, terminó
en `sin_datos` con una consulta perfectamente razonable—. La búsqueda se hace
sobre los archivos que existen, no sobre la cadencia teórica: si falta el
escaneo más próximo, se toma el siguiente, hasta `TOLERANCIA_INSTANTE_MIN`
minutos y sin salir del día pedido. `seleccionar()` es quien aplica esto.

Cuando el fin es anterior al inicio, la ventana **cruza la medianoche**:
`22:00-02:00` cubre de las 22:00 a las 23:59 y de las 00:00 a las 02:00 del
**mismo día juliano**. Ésa es la interpretación que el estimador ya usaba
(`config.py`, cálculo de `minute_range` con `% 1440`); la recuperación no la
implementaba, y una ventana así validaba con estimación distinta de cero pero
recuperaba cero archivos, terminando en `completado` sin aviso al usuario.

Este módulo es la única definición de esa semántica. Todo lo que decida si un
archivo cae dentro de una ventana debe pasar por aquí.
"""

import re

MINUTOS_DIA = 24 * 60

# Hasta dónde se busca el escaneo más cercano a un instante. Media hora alcanza
# a los productos horarios (SST) y a los de 15 min (DMW) y deja de sobra a las
# cadencias de 5 y 10 min, aunque falte algún escaneo.
TOLERANCIA_INSTANTE_MIN = 30

# Sello de inicio en un nombre de archivo: `_s20262901201174` en los .nc
# (Lustre diario y S3) y `-s20260760746` en los .tgz del árbol semanal.
_SELLO_RE = re.compile(r'[-_]s(\d{4})(\d{3})(\d{2})(\d{2})')
# Todos los sellos (inicio, fin, creación), para quitarlos al formar la clave.
_SELLOS_RE = re.compile(r'[-_][sec]\d{8,}')


def _a_minutos(texto: str) -> int:
    """`HH:MM`, `HHMM` o `HH` -> minutos desde la medianoche."""
    s = texto.strip().replace(":", "")
    if not s.isdigit() or len(s) not in (2, 4):
        raise ValueError(f"Hora no reconocida: {texto!r}")
    horas = int(s[:2])
    minutos = int(s[2:4]) if len(s) == 4 else 0
    if not (0 <= horas <= 23 and 0 <= minutos <= 59):
        raise ValueError(f"Hora fuera de rango: {texto!r}")
    return horas * 60 + minutos


def parsear(horario_str: str):
    """`(inicio, fin, cruza_medianoche)` en minutos desde la medianoche.

    Un instante sin guion devuelve `inicio == fin`. Lanza ValueError si el
    formato no se reconoce; quien llame decide si omitir la ventana o fallar.
    """
    partes = horario_str.split("-")
    if len(partes) > 2:
        raise ValueError(f"Ventana con más de un guion: {horario_str!r}")
    inicio = _a_minutos(partes[0])
    fin = _a_minutos(partes[1]) if len(partes) > 1 else inicio
    return inicio, fin, fin < inicio


def contiene(horario_str: str, minuto_del_dia: int) -> bool:
    """¿El minuto cae dentro de la ventana? Extremos incluidos."""
    inicio, fin, cruza = parsear(horario_str)
    if cruza:
        return minuto_del_dia >= inicio or minuto_del_dia <= fin
    return inicio <= minuto_del_dia <= fin


def alguna_contiene(horarios_list, minuto_del_dia: int) -> bool:
    """¿Alguna de las ventanas contiene el minuto? Las ilegibles se omiten."""
    for horario_str in horarios_list:
        try:
            if contiene(horario_str, minuto_del_dia):
                return True
        except ValueError:
            continue
    return False


def minuto_de_archivo(hora, minuto) -> int:
    """Minutos desde la medianoche a partir de las dos piezas de un nombre."""
    return int(hora) * 60 + int(minuto)


def es_instante(horario_str: str) -> bool:
    """`HH:MM` sin guion. `11:00-11:00` es un rango (de un minuto), no esto."""
    parsear(horario_str)
    return "-" not in horario_str


def alcance(horario_str: str):
    """`(inicio, fin, cruza)` de lo que hay que mirar para servir la ventana.

    Un rango se mira tal cual. Un instante, `TOLERANCIA_INSTANTE_MIN` a cada
    lado, recortado al día: el más cercano a las 00:05 no es el de las 23:58
    del día anterior, que pertenece a otra fecha de la consulta.
    """
    inicio, fin, cruza = parsear(horario_str)
    if not es_instante(horario_str):
        return inicio, fin, cruza
    return (max(0, inicio - TOLERANCIA_INSTANTE_MIN),
            min(MINUTOS_DIA - 1, inicio + TOLERANCIA_INSTANTE_MIN),
            False)


def alcanza(horario_str: str, minuto_del_dia: int) -> bool:
    """¿Un archivo de ese minuto podría servir a la ventana?

    Para un rango es `contiene()`. Para un instante, que esté dentro de la
    tolerancia: dice a qué ventana pertenece un archivo ya elegido (p. ej. al
    rehacer una consulta con lo que falló), no lo elige.
    """
    inicio, fin, cruza = alcance(horario_str)
    if cruza:
        return minuto_del_dia >= inicio or minuto_del_dia <= fin
    return inicio <= minuto_del_dia <= fin


def sello_de(nombre: str):
    """`(AAAAJJJ, minuto_del_dia)` del inicio, o None si el nombre no lo trae."""
    m = _SELLO_RE.search(nombre)
    if not m:
        return None
    anio, jjj, hora, minuto = m.groups()
    if int(hora) > 23 or int(minuto) > 59:
        return None
    return anio + jjj, minuto_de_archivo(hora, minuto)


def clave_sin_instante(nombre: str) -> str:
    """El nombre sin sus sellos de tiempo: qué banda o producto es, no cuándo.

    `OR_ABI-L1b-RadC-M6C13_G19_s..._e..._c....nc` -> `OR_ABI-L1b-RadC-M6C13_G19.nc`.
    Dos archivos con la misma clave son escaneos distintos de lo mismo, y de
    ellos un instante se queda con uno.
    """
    return _SELLOS_RE.sub("", nombre)


def seleccionar(candidatos, horarios_list):
    """Lo que las ventanas piden de entre `candidatos`, en su orden original.

    `candidatos` son tuplas `(elemento, minuto_del_dia, clave)`, todas del
    mismo día. Un rango toma lo que contiene. Un instante toma, por cada
    clave, el más cercano dentro de la tolerancia; con empate (FD a las
    `HH:05`) el posterior. Las ventanas ilegibles se omiten.
    """
    candidatos = list(candidatos)
    rangos, instantes = [], []
    for h in horarios_list:
        try:
            inicio, _, _ = parsear(h)
        except ValueError:
            continue
        if es_instante(h):
            instantes.append(inicio)
        else:
            rangos.append(h)

    elegidos = set()
    for i, (_, minuto, _) in enumerate(candidatos):
        if any(contiene(h, minuto) for h in rangos):
            elegidos.add(i)

    for instante in instantes:
        mejor = {}  # clave -> ((distancia, -minuto), [índices])
        for i, (_, minuto, clave) in enumerate(candidatos):
            distancia = abs(minuto - instante)
            if distancia > TOLERANCIA_INSTANTE_MIN:
                continue
            orden = (distancia, -minuto)
            actual = mejor.get(clave)
            if actual is None or orden < actual[0]:
                mejor[clave] = (orden, [i])
            elif orden == actual[0]:
                actual[1].append(i)
        for _, indices in mejor.values():
            elegidos.update(indices)

    return [c[0] for i, c in enumerate(candidatos) if i in elegidos]


def filtrar_nombres(archivos, fecha_jjj: str, horarios_list):
    """Los archivos (rutas o nombres) del día `AAAAJJJ` que piden las ventanas.

    Es el filtro de toda la recuperación: Lustre (semanal y diario) y S3 lo
    usan los tres. Lo que no trae sello reconocible, o es de otro día, no
    entra.
    """
    candidatos = []
    for archivo in archivos:
        nombre = archivo.name if hasattr(archivo, "name") else str(archivo).rsplit("/", 1)[-1]
        sello = sello_de(nombre)
        if sello is None or sello[0] != fecha_jjj:
            continue
        candidatos.append((archivo, sello[1], clave_sin_instante(nombre)))
    return seleccionar(candidatos, horarios_list)


def horas_cubiertas(horario_str):
    """Horas (0-23) que la ventana toca, en orden, para enumerar prefijos.

    Con cruce de medianoche devuelve las dos partes: `22:00-02:00` da
    [22, 23, 0, 1, 2]. Es lo que S3 necesita para listar por hora. Un instante
    cubre su alcance: el más cercano a las 11:00 puede ser de las 10:56.
    """
    inicio, fin, cruza = alcance(horario_str)
    h_ini, h_fin = inicio // 60, fin // 60
    if not cruza:
        return list(range(h_ini, h_fin + 1))
    return list(range(h_ini, 24)) + list(range(0, h_fin + 1))


def duracion_minutos(horario_str) -> int:
    """Extensión de la ventana. Un instante mide 0."""
    inicio, fin, cruza = parsear(horario_str)
    if cruza:
        return (MINUTOS_DIA - inicio) + fin
    return fin - inicio


def duracion_horas(horario_str) -> float:
    return duracion_minutos(horario_str) / 60.0
