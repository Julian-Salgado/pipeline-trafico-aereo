import pandas as pd
import json
import os
from datetime import datetime

COLUMNAS = [
    "icao24",           
    "callsign",         
    "pais_origen",      
    "tiempo_posicion",  
    "ultimo_contacto", 
    "longitud",       
    "latitud",         
    "altitud_barometrica", 
    "en_tierra",        
    "velocidad",       
    "direccion",        
    "tasa_vertical",   
    "sensores",         
    "altitud_geometrica", 
    "squawk",          
    "spi",              
    "fuente_posicion"   
]


def cargar_datos_crudos(ruta_archivo):

    with open(ruta_archivo, "r", encoding="utf-8") as archivo:
        datos = json.load(archivo)

    timestamp_captura = datos["time"]
    aviones = datos["states"]

    # Crear el DataFrame asignando los nombres de columnas
    df = pd.DataFrame(aviones, columns=COLUMNAS)

    df["fecha_captura"] = datetime.fromtimestamp(timestamp_captura)

    print(f"Cargados {len(df)} registros crudos")
    return df


def limpiar_datos(df):

    total_original = len(df)
    df["callsign"] = df["callsign"].str.strip()

    df = df[df["callsign"].notna() & (df["callsign"] != "")]
    print(f"Eliminados {total_original - len(df)} aviones sin callsign")

    df = df.drop(columns=["sensores", "spi", "fuente_posicion"])

    df["tiempo_posicion"] = pd.to_datetime(df["tiempo_posicion"], unit="s", errors="coerce")
    df["ultimo_contacto"] = pd.to_datetime(df["ultimo_contacto"], unit="s", errors="coerce")

    df["velocidad_kmh"] = (df["velocidad"] * 3.6).round(2)

    df["altitud_pies"] = (df["altitud_barometrica"] * 3.28084).round(0)

    print(f"Datos limpios: {len(df)} registros")
    return df


def generar_resumen(df):

    resumen = {}

    resumen["por_pais"] = (
        df["pais_origen"]
        .value_counts()
        .reset_index()
    )
    resumen["por_pais"].columns = ["pais", "total_aviones"]

    resumen["estado_vuelo"] = (
        df["en_tierra"]
        .map({True: "En tierra", False: "En vuelo"})
        .value_counts()
        .reset_index()
    )
    resumen["estado_vuelo"].columns = ["estado", "total"]

    en_vuelo = df[df["en_tierra"] == False]

    resumen["estadisticas"] = {
          "total_aviones": len(df),
          "en_vuelo": len(en_vuelo),
          "en_tierra": len(df) - len(en_vuelo),
          "velocidad_promedio_kmh": float(round(en_vuelo["velocidad_kmh"].mean(), 2)),
          "velocidad_maxima_kmh": float(round(en_vuelo["velocidad_kmh"].max(), 2)),
          "altitud_promedio_pies": float(round(en_vuelo["altitud_pies"].mean(), 0)),
          "altitud_maxima_pies": float(round(en_vuelo["altitud_pies"].max(), 0)),
    }

    print("\n========== RESUMEN DEL TRÁFICO AÉREO ==========")
    print(f"Total de aviones detectados: {resumen['estadisticas']['total_aviones']}")
    print(f"En vuelo: {resumen['estadisticas']['en_vuelo']}")
    print(f"En tierra: {resumen['estadisticas']['en_tierra']}")
    print(f"Velocidad promedio: {resumen['estadisticas']['velocidad_promedio_kmh']} km/h")
    print(f"Velocidad máxima: {resumen['estadisticas']['velocidad_maxima_kmh']} km/h")
    print(f"Altitud promedio: {resumen['estadisticas']['altitud_promedio_pies']} pies")
    print(f"Altitud máxima: {resumen['estadisticas']['altitud_maxima_pies']} pies")
    print(f"\nTop 5 países:")
    print(resumen["por_pais"].head().to_string(index=False))
    print("================================================\n")

    return resumen


def transformar(ruta_archivo):

    df = cargar_datos_crudos(ruta_archivo)

    df = limpiar_datos(df)

    resumen = generar_resumen(df)

    for col in df.select_dtypes(include=["float64"]).columns:
          df[col] = df[col].apply(lambda x: float(x) if pd.notna(x) else None)

    os.makedirs("data", exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    ruta_csv = f"data/vuelos_limpios_{timestamp}.csv"
    df.to_csv(ruta_csv, index=False, encoding="utf-8")
    print(f"Datos limpios guardados en {ruta_csv}")

    return df, resumen


if __name__ == "__main__":
    import glob

    archivos = glob.glob("data/vuelos_*.json")
    if not archivos:
        print("No hay archivos JSON en data/. Ejecuta primero extract.py")
    else:
        ultimo = max(archivos)
        print(f"Procesando: {ultimo}")
        transformar(ultimo)