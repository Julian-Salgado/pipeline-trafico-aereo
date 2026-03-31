CREATE TABLE IF NOT EXISTS capturas (
    id SERIAL PRIMARY KEY,
    fecha_captura TIMESTAMP,
    total_aviones INTEGER,
    en_vuelo INTEGER,
    en_tierra INTEGER,
    velocidad_promedio NUMERIC(10, 2),
    altitud_promedio NUMERIC(10, 2),
    creado_en TIMESTAMP DEFAULT CURRENT_TIMESTAMP
);

CREATE TABLE IF NOT EXISTS vuelos (
    id SERIAL PRIMARY KEY,
    captura_id INTEGER REFERENCES capturas(id),
    icao24 VARCHAR(10),
    callsign VARCHAR(20),
    pais_origen VARCHAR(100),
    longitud NUMERIC(12, 6),
    latitud NUMERIC(12, 6),
    altitud_barometrica NUMERIC(10, 2),
    en_tierra BOOLEAN,
    velocidad NUMERIC(10, 2),
    velocidad_kmh NUMERIC(10, 2),
    direccion NUMERIC(10, 2),
    tasa_vertical NUMERIC(10, 2),
    altitud_geometrica NUMERIC(10, 2),
    altitud_pies NUMERIC(10, 0),
    squawk VARCHAR(10),
    tiempo_posicion TIMESTAMP,
    ultimo_contacto TIMESTAMP,
    fecha_captura TIMESTAMP
);