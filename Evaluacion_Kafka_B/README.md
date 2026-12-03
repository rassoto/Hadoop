# Evaluación Kafka · Forma B

**Estudiante** Matias Soto Lopez ([rassoto](https://github.com/rassoto))  
**Fuente** [Citybikes · Bicing de Barcelona · estado de estaciones GBFS v2](https://api.citybik.es/gbfs/2/bicing/station_status.json)

El productor consulta Citybikes periódicamente y publica un JSON por estación en `bicing_abastecimiento_rassoto`, con `station_id` como clave. Spark Structured Streaming conserva las observaciones y sus posiciones Kafka en archivos JSON. El análisis batch elige el mayor `last_reported` por estación. En los empates, prioriza la partición mayor y, dentro de ella, el offset mayor. Para un corte vacío, el porcentaje es `null`.

## Preparar Kafka y el entorno Python

Ejecutar en el anfitrión Ubuntu, desde `Evaluacion_Kafka_B` en el fork. Reutilizar el entorno y los contenedores del laboratorio.

```bash
source ~/kafka-lab-venv/bin/activate
python -c 'import requests, kafka; print("Dependencias Python disponibles")'
sudo docker ps --format 'table {{.Names}}\t{{.Status}}'
sudo docker exec kafka bash -lc 'kafka-topics --bootstrap-server localhost:9092 --create --if-not-exists --topic bicing_abastecimiento_rassoto --partitions 3 --replication-factor 1 && kafka-topics --bootstrap-server localhost:9092 --describe --topic bicing_abastecimiento_rassoto'
```

## Capturar observaciones

En una terminal, copiar el programa a `spark-master` e iniciar la consulta. Los micro-lotes y los offsets se imprimen en la consola. El checkpoint está en `/tmp/evaluacion_kafka_b_rassoto/checkpoint` dentro del contenedor.

```bash
sudo docker cp procesamiento_spark.py spark-master:/tmp/procesamiento_spark.py &&
sudo docker exec -it spark-master bash -lc 'exec /spark/bin/spark-submit --master "local[1]" --packages org.apache.spark:spark-sql-kafka-0-10_2.11:2.4.0 /tmp/procesamiento_spark.py streaming'
```

En otra sesión Ubuntu, desde el mismo directorio y con el entorno virtual activo, ejecutar el productor.

```bash
python -u productor_citybikes.py --consultas 2 --intervalo 60
```

Si el broker anuncia el nombre del contenedor y Ubuntu no lo resuelve, ejecutar el productor con su nombre y dirección actuales. La resolución temporal se aplica dentro de ese proceso Python.

```bash
read -r nombre_broker ip_broker < <(
  sudo docker inspect --format '{{.Config.Hostname}} {{(index .NetworkSettings.Networks "hadoop_net_pet").IPAddress}}' kafka
) &&
KAFKA_BOOTSTRAP_HOST="$ip_broker:9092" KAFKA_HOST_ANUNCIADO="$nombre_broker" \
  KAFKA_IP_CONTENEDOR="$ip_broker" python -u productor_citybikes.py --consultas 2 --intervalo 60
```

Registrar las confirmaciones del productor y la descripción del tópico en `evidencias/kafka.png`. Esperar a que Spark confirme el procesamiento de las publicaciones y detener la consulta con `Ctrl+C`.

## Calcular y recuperar el corte

En la terminal de Spark, ejecutar el análisis batch sobre los JSON acumulados y copiar el archivo generado a la carpeta de entrega.

```bash
sudo docker exec -it spark-master bash -lc 'exec /spark/bin/spark-submit --master "local[1]" /tmp/procesamiento_spark.py indicadores' &&
mkdir -p resultados evidencias &&
sudo docker cp spark-master:/tmp/evaluacion_kafka_b_rassoto/indicadores.json resultados/indicadores.json &&
cat resultados/indicadores.json
```

Registrar en `evidencias/spark.png` los micro-lotes de Structured Streaming y el cálculo batch. Usar el JSON del mismo corte para la actualización manual de Google Sheets y el dashboard. Los conteos con y sin bicicletas deben sumar el total, y el porcentaje se calcula en Spark como `100 × estaciones sin bicicletas / total`.


## Dashboard y resultados

[Ver el dashboard público de Bicing en Looker Studio](https://datastudio.google.com/reporting/7174a05e-dbac-41a7-a5e0-66333c185e46/page/tEnnC)

El corte del 3 de diciembre de 2026 a las 18:47:07 UTC (15:47:07 en Chile) contiene **547 estaciones**: 474 con bicicletas y 73 sin bicicletas (13,35 %). El dashboard se actualiza manualmente a partir del mismo corte que [el JSON de Spark](resultados/indicadores.json).

La [evidencia de Kafka](evidencias/kafka.png) muestra 547 mensajes en cada una de dos consultas. La [evidencia de Spark](evidencias/spark.png) reúne las capturas de los dos micro-lotes y del cálculo batch.
