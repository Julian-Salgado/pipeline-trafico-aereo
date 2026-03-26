import psycopg2
import pandas as pd
import os
from dotenv import load_dotenv
from datetime import datetime

load_dotenv()

def conectar_db():

    try:
        conexion = psycopg2.connect(
            host=os.getenv("DB_HOST"),
            port=os.getenv("DB_PORT"),
            dbname=os.getenv("DB_NAME"),
            user=os.getenv("DB_USER"),
            password=os.getenv("DB_PASSWORD")
        )
        print("Conectado a PostgreSQL")
        return conexion
    except psycopg2.Error as e:
        print(f"No se pudo conectar a PostgreSQL: {e}")
        return None


def insertar_captura(cursor, df):

    en_vuelo = df[df["en_tierra"] == False]

    cursor.execute(
    """
    INSERT INTO capturas (
        fecha_captura, total_aviones, en_vuelo, en_tierra,
        velocidad_promedio, altitud_promedio
    ) VALUES (%s, %s, %s, %s, %s, %s)
    RETURNING id
    """,
    (
        df["fecha_captura"].iloc[0],
        int(len(df)),
        int(len(en_vuelo)),
        int(len(df) - len(en_vuelo)),
        float(round(en_vuelo["velocidad_kmh"].mean(), 2)),
        float(round(en_vuelo["altitud_pies"].mean(), 2))
    )
)

    captura_id = cursor.fetchone()[0]
    print(f"Captura registrada con ID: {captura_id}")
    return captura_id


def insertar_vuelos(cursor, df, captura_id):

    registros = 0

    for _, fila in df.iterrows():
        cursor.execute("""
            INSERT INTO vuelos (
                captura_id, icao24, callsign, pais_origen,
                longitud, latitud, altitud_barometrica, en_tierra,
                velocidad, velocidad_kmh, direccion, tasa_vertical,
                altitud_geometrica, altitud_pies, squawk,
                tiempo_posicion, ultimo_contacto, fecha_captura
            ) VALUES (
                %s, %s, %s, %s, %s, %s, %s, %s,
                %s, %s, %s, %s, %s, %s, %s, %s, %s, %s
            )
        """, (
            captura_id,
            fila.get("icao24"),
            fila.get("callsign"),
            fila.get("pais_origen"),
            fila.get("longitud"),
            fila.get("latitud"),
            fila.get("altitud_barometrica"),
            fila.get("en_tierra"),
            fila.get("velocidad"),
            fila.get("velocidad_kmh"),
            fila.get("direccion"),
            fila.get("tasa_vertical"),
            fila.get("altitud_geometrica"),
            fila.get("altitud_pies"),
            fila.get("squawk"),
            fila.get("tiempo_posicion"),
            fila.get("ultimo_contacto"),
            fila.get("fecha_captura")
        ))
        registros += 1

    print(f"{registros} vuelos insertados")
    return registros


def cargar(ruta_csv):

    df = pd.read_csv(ruta_csv)
    print(f"Leyendo {len(df)} registros de {ruta_csv}")

    # Conectar a la base de datos
    conexion = conectar_db()
    if conexion is None:
        return False

    try:
        cursor = conexion.cursor()
        captura_id = insertar_captura(cursor, df)

        insertar_vuelos(cursor, df, captura_id)

        conexion.commit()
        print("Datos cargados exitosamente")
        return True

    except Exception as e:
        conexion.rollback()
        print(f"Falló la carga: {e}")
        return False

    finally:
        cursor.close()
        conexion.close()
        print("Conexión cerrada")


if __name__ == "__main__":
    import glob

    archivos = glob.glob("data/vuelos_limpios_*.csv")
    if not archivos:
        print("No hay archivos CSV limpios. Ejecuta primero transform.py")
    else:
        ultimo = max(archivos)
        print(f"Cargando: {ultimo}")
        cargar(ultimo)