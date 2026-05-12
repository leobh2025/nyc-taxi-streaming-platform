# NYC Taxi Streaming Data Platform

## Visão Geral

Este projeto implementa uma plataforma completa de streaming e processamento batch utilizando o dataset NYC Taxi Fare Prediction do Kaggle.

A solução simula eventos de corridas de táxi em tempo real, processa os eventos através do Kafka, armazena os dados em uma arquitetura Lakehouse utilizando arquivos Parquet, realiza agregações analíticas com Spark e expõe os dados processados através de uma API FastAPI.

O objetivo principal deste projeto é demonstrar boas práticas de Engenharia de Dados e Engenharia de Software, incluindo ingestão streaming, arquitetura em camadas de Data Lake, processamento analítico, consumo via API e testes automatizados.

# Visual da Arquitetura Proposta
<p align="center">
  <img src="./images/arquitetura.png" alt="Arquitetura da Plataforma NYC Taxi Streaming" width="1000">
</p>


# Dataset

Dataset utilizado:

https://www.kaggle.com/competitions/new-york-city-taxi-fare-prediction/data

O dataset original possui vários gigabytes. Para desenvolvimento local e testes foi utilizada uma amostra controlada (`train_sample.csv`).

---

# Arquitetura

```mermaid
flowchart LR

A[train_sample.csv]
--> B[Producer Python]

B --> C[Kafka Topic taxi-rides]

C --> D[Consumer Python]

D --> E[Bronze Layer Parquet]

E --> F[Spark Silver Processing]

F --> G[Spark Gold Aggregations]

G --> H[DuckDB]

H --> I[FastAPI]
```

---

# Tecnologias Utilizadas

| Tecnologia | Objetivo |
|---|---|
| Python | Linguagem principal da solução |
| Kafka | Plataforma de streaming |
| Docker Compose | Infraestrutura local |
| PySpark | Processamento batch |
| Parquet | Armazenamento analítico |
| FastAPI | Camada de API |
| DuckDB | Engine SQL para consulta dos Parquets |
| Pytest | Testes unitários |

---

# Estrutura do Projeto

```text
nyc-taxi-case/
│
├── data/
│   ├── raw/
│   └── lake/
│       ├── bronze/
│       ├── silver/
│       └── gold/
│
├── src/
│   ├── producer/
│   ├── consumer/
│   ├── processing/
│   └── api/
│
├── tests/
│
├── docker-compose.yml
├── requirements.txt
├── README.md
└── ARCHITECTURE.md
```

---

# Camadas do Data Lake

## Bronze Layer

A camada Bronze armazena os eventos brutos consumidos do Kafka em formato Parquet.

Características:

- Dados brutos
- Dados imutáveis
- Particionamento por data de ingestão
- Preservação da rastreabilidade

---

## Silver Layer

A camada Silver aplica regras de qualidade e padronização.

Transformações realizadas:

- Remoção de tarifas inválidas
- Remoção de quantidade de passageiros inválida
- Remoção de coordenadas nulas
- Conversão de timestamps
- Enriquecimento de datas

---

## Gold Layer

A camada Gold contém datasets analíticos prontos para consumo.

Datasets gerados:

- rides_by_hour
- rides_by_location
- daily_revenue

---

# Fluxo Streaming

## Producer

O producer lê o dataset CSV e simula eventos em tempo real publicando mensagens no Kafka.

Responsabilidades:

- Leitura do CSV
- Normalização dos eventos
- Publicação dos eventos no tópico Kafka

---

## Kafka

O Kafka é responsável por desacoplar produtores e consumidores.

Benefícios:

- Escalabilidade
- Reprocessamento
- Bufferização dos eventos
- Independência entre serviços

---

## Consumer

O consumer lê os eventos do Kafka e grava arquivos Parquet na camada Bronze.

Responsabilidades:

- Consumo das mensagens
- Escrita em lote
- Geração de arquivos particionados

---

# Processamento Batch

O Spark é responsável por:

- Ler os dados da Bronze
- Aplicar transformações
- Criar datasets Silver
- Gerar agregações analíticas Gold

O processamento é executado através de jobs batch Spark.

---

# API

A FastAPI expõe endpoints analíticos sobre os datasets da camada Gold.

Documentação da API:

```text
http://127.0.0.1:8000/docs
```

---

# Endpoints da API

## Health Check

```http
GET /health
```

---

## Corridas por Data

```http
GET /rides/by-date
```

Parâmetros:

| Parâmetro | Descrição |
|---|---|
| start_date | Data inicial |
| end_date | Data final |

---

## Corridas por Hora

```http
GET /rides/by-hour
```

Parâmetros:

| Parâmetro | Descrição |
|---|---|
| date | Data selecionada |

---

## Corridas por Localização

```http
GET /rides/by-location
```

Parâmetros:

| Parâmetro | Descrição |
|---|---|
| min_lat | Latitude mínima |
| max_lat | Latitude máxima |
| min_lon | Longitude mínima |
| max_lon | Longitude máxima |

---

# Como Executar

## 1. Clonar o Repositório

```bash
git clone <repository_url>
cd nyc-taxi-case
```

---

## 2. Criar Ambiente Virtual

```bash
python -m venv venv
```

Ativar:

### Windows

```bash
.\venv\Scripts\activate
```

---

## 3. Instalar Dependências

```bash
pip install -r requirements.txt
```

---

## 4. Subir Kafka

```bash
docker compose up -d
```

---

## 5. Criar Tópico Kafka

```bash
docker exec -it kafka kafka-topics --create --topic taxi-rides --bootstrap-server localhost:9092 --partitions 1 --replication-factor 1
```

---

## 6. Executar Consumer

```bash
python src/consumer/consumer.py
```

---

## 7. Executar Producer

```bash
python src/producer/producer.py --limit 1000 --delay 0.01
```

---

## 8. Executar Processamento Silver

```bash
docker run --rm -v "C:\Projetos\nyc-taxi-case:/app" -w /app apache/spark:3.5.1 /opt/spark/bin/spark-submit src/processing/silver_transform.py
```

---

## 9. Executar Agregações Gold

```bash
docker run --rm -v "C:\Projetos\nyc-taxi-case:/app" -w /app apache/spark:3.5.1 /opt/spark/bin/spark-submit src/processing/gold_aggregations.py
```

---

## 10. Subir API

```bash
uvicorn src.api.main:app --reload
```

---

# Executando os Testes

```bash
pytest -v
```

---

# Cobertura de Testes

O projeto possui testes unitários para:

- Validação de schema dos eventos
- Regras de qualidade dos dados
- Existência da camada Gold
- Endpoint de health da API

---

# Decisões Técnicas

## Por que Kafka?

Kafka foi escolhido para simular uma arquitetura streaming real, permitindo desacoplamento entre producer e consumer, além de suportar reprocessamento dos eventos.

---

## Por que Parquet?

Parquet fornece armazenamento colunar eficiente, otimizado para workloads analíticos e leitura seletiva.

---

## Por que Bronze / Silver / Gold?

A arquitetura em camadas separa ingestão, qualidade e consumo analítico.

Benefícios:

- Rastreabilidade
- Reprocessamento
- Separação de responsabilidades
- Melhor manutenção

---

## Por que Spark?

Spark é adequado para processamento batch distribuído, leitura eficiente de Parquet e agregações analíticas.

---

## Por que DuckDB?

DuckDB permite executar SQL diretamente sobre arquivos Parquet sem necessidade de um banco analítico externo.

---

## Por que FastAPI?

FastAPI oferece APIs leves, modernas, performáticas e com documentação automática via Swagger.

---

# Evolução para Produção

Em ambiente produtivo, esta solução poderia evoluir para:

- AWS MSK / Confluent Kafka
- S3 / ADLS / GCS
- Delta Lake ou Apache Iceberg
- Databricks / EMR
- Schema Registry
- Great Expectations
- CI/CD
- Observabilidade e monitoramento
- Infraestrutura como código
- Kubernetes

---

# Trade-offs

Esta implementação prioriza:

- Simplicidade
- Reprodutibilidade
- Clareza arquitetural
- Fluxo ponta a ponta funcional

Em vez de adicionar complexidade excessiva de infraestrutura.

---

# Autor

Leandro Nascimento

Senior Data Engineer