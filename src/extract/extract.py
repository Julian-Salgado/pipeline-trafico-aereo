import requests
import json
import os
from datetime import datetime


def extraer_datos():
    url = "https://opensky-network.org/api/states/all"
    parametros = {
        "lamin": 14,
        "lamax": 33,
        "lomin": -118,
        "lomax": -86
    }

    print(f"[{datetime.now()}] Conectando a OpenSky API...")

    try:
        respuesta = requests.get(url, params=parametros, timeout=30)
        respuesta.raise_for_status()
    except requests.exceptions.RequestException as e:
        print(f"[ERROR] No se pudo conectar a la API: {e}")
        return None

    datos = respuesta.json()
    total_aviones = len(datos.get("states", []))
    print(f"[OK] Se descargaron {total_aviones} aviones")

    # Guardar en la carpeta data/ con la fecha y hora en el nombre
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    nombre_archivo = f"data/vuelos_{timestamp}.json"

    os.makedirs("data", exist_ok=True)

    with open(nombre_archivo, "w", encoding="utf-8") as archivo:
        json.dump(datos, archivo, ensure_ascii=False, indent=2)

    print(f"[OK] Datos guardados en {nombre_archivo}")
    return nombre_archivo


if __name__ == "__main__":
    extraer_datos()