import argparse
import json
import os
import socket
import time
from datetime import datetime, timezone


URL = "https://api.citybik.es/gbfs/2/bicing/station_status.json"
TOPICO = "bicing_abastecimiento_rassoto"


def extraer_estaciones(respuesta):
    datos = respuesta.get("data") if isinstance(respuesta, dict) else None
    estaciones = datos.get("stations") if isinstance(datos, dict) else None
    if not isinstance(estaciones, list):
        raise ValueError("La respuesta de Citybikes carece de data.stations")

    validas = []
    for estacion in estaciones:
        if not isinstance(estacion, dict):
            continue
        clave = estacion.get("station_id")
        bicicletas = estacion.get("num_bikes_available")
        anclajes = estacion.get("num_docks_available")
        reporte = estacion.get("last_reported")
        if not isinstance(clave, str) or not clave.strip():
            continue
        if type(bicicletas) is not int or bicicletas < 0:
            continue
        if type(reporte) is not int or reporte < 0:
            continue
        if anclajes is not None and (type(anclajes) is not int or anclajes < 0):
            continue
        validas.append({
            "station_id": clave,
            "num_bikes_available": bicicletas,
            "num_docks_available": anclajes,
            "last_reported": reporte,
        })
    return validas


def configurar_resolucion_local():
    nombre = os.getenv("KAFKA_HOST_ANUNCIADO")
    direccion = os.getenv("KAFKA_IP_CONTENEDOR")
    if bool(nombre) != bool(direccion):
        raise SystemExit("Define KAFKA_HOST_ANUNCIADO y KAFKA_IP_CONTENEDOR juntos")
    if nombre:
        resolver_original = socket.getaddrinfo

        def resolver_broker(host, port, *args, **kwargs):
            return resolver_original(
                direccion if host == nombre else host, port, *args, **kwargs
            )

        socket.getaddrinfo = resolver_broker


def main():
    parser = argparse.ArgumentParser(description="Publicar observaciones de Bicing en Kafka")
    parser.add_argument("--intervalo", type=int, default=60, help="Segundos entre consultas")
    parser.add_argument("--consultas", type=int, help="Cantidad de consultas; sin límite por defecto")
    args = parser.parse_args()
    if args.intervalo < 1 or (args.consultas is not None and args.consultas < 1):
        parser.error("El intervalo y la cantidad de consultas deben ser positivos")

    configurar_resolucion_local()
    import requests
    from kafka import KafkaProducer

    broker = os.getenv("KAFKA_BOOTSTRAP_HOST", "localhost:9092")
    productor = KafkaProducer(bootstrap_servers=broker, acks="all", max_block_ms=8000)
    try:
        with requests.Session() as sesion:
            numero = 0
            while args.consultas is None or numero < args.consultas:
                numero += 1
                try:
                    respuesta = sesion.get(URL, timeout=20)
                    respuesta.raise_for_status()
                    estaciones = extraer_estaciones(respuesta.json())
                except (requests.RequestException, ValueError) as error:
                    print("Consulta {} sin datos válidos: {}".format(numero, error), flush=True)
                    if args.consultas is not None:
                        raise SystemExit(1)
                else:
                    fecha = datetime.now(timezone.utc).isoformat(timespec="seconds")
                    print("Consulta {} | {} | {} observaciones válidas".format(
                        numero, fecha, len(estaciones)
                    ), flush=True)
                    confirmaciones = []
                    for estacion in estaciones:
                        clave = estacion["station_id"].encode("utf-8")
                        valor = json.dumps(estacion, ensure_ascii=False).encode("utf-8")
                        confirmaciones.append(productor.send(TOPICO, key=clave, value=valor))

                    for indice, confirmacion in enumerate(confirmaciones):
                        posicion = confirmacion.get(timeout=20)
                        if indice < 5:
                            print("Confirmado | tópico={} | partición={} | offset={} | station_id={}".format(
                                TOPICO, posicion.partition, posicion.offset, estaciones[indice]["station_id"]
                            ), flush=True)
                    print("Consulta {} | tópico={} | publicados={}".format(
                        numero, TOPICO, len(confirmaciones)
                    ), flush=True)

                if args.consultas is None or numero < args.consultas:
                    time.sleep(args.intervalo)
    except KeyboardInterrupt:
        print("Productor detenido por el usuario", flush=True)
    finally:
        productor.close(timeout=5)


if __name__ == "__main__":
    main()
