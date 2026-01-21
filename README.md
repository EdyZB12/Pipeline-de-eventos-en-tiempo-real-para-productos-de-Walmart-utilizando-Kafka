# Pipeline de eventos para productos Walmart con Kafka

Se simula un pipeline de eventos en tiempo real para productos de Walmart utilizando **Kafka**, **PostgreSQL** y **Metabase**, partiendo de un **dataset CSV estático**. 

El objetivo es demostrar el diseño y la implementación de un pipeline de datos orientado a eventos, similar a escenarios reales de comercio electrónico.

# Resumen

Se realiza un proceso **ETL offline** para limpiar y prepara un dataset de productos a partir del CSV limpio posteriormente se utiliza **productores Kafka para simular eventos de productos en un cierto tiempo determinado. Los eventos son consumidos y almacenadas en **PostgreSQL** y se generan métricas agregadas por hora, por último se analizan y visualizan los resultados con **Metabase**.

## Tech Stack 
-Python
-Apache Kafka 
-PostgreSQL 
-Docker and Docker Compose
-Metabase

## Arquitectura 
CSV limpi -> Productor Kafka -> Kafka Topics -> Consumers -> PostgreSQL -> Metabase

## Como correr este proyecto. 

Paso 1. Vamos a clonar el repositorio, con: "git clone https://github.com/EdyZB12/kafka-walmart-pipeline.git
cd kafka-walmart-pipeline".

Paso 2. Levantamos la infrastructura: 

docker-compose up -d

Paso 3. Activamos el entorno virtual. 

source venv/bin/activate

Paso 4. Por último vamos a correr los scripts como sigue: productos de vendedores desde CSV, consumers y loader de métricas horarias. 


## Author

Víctor Eduardo. 
Lic. en Física | Lic. en Matemáticas | Ingeniero de datos. 

## Nota

Los datos no provienen de walmart directamente, este proyecto fue realizado para fines de simulación. 


