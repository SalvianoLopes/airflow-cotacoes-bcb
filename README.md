# Cotações BCB: ETL diário com Apache Airflow

Pipeline de dados que coleta, todo dia útil, o **dólar (venda)** e a **meta Selic** na API de dados abertos do Banco Central do Brasil e grava os valores em um banco PostgreSQL. A orquestração é feita pelo Apache Airflow, em containers Docker.

## Fluxo

    create_table  ->  extract  ->  transform  ->  load

| Tarefa | O que faz |
|---|---|
| `create_table` | Cria a tabela `cotacoes` se ela ainda não existir |
| `extract` | Busca os últimos 30 dias de cada série na API do BCB |
| `transform` | Converte a data (texto `dd/mm/aaaa`) em data real e o valor (texto) em número |
| `load` | Grava no PostgreSQL com `INSERT ... ON CONFLICT DO UPDATE` |

O DAG `cotacoes_bcb` roda de segunda a sexta, às 19h (horário de Brasília).

## Decisões de projeto

- **Sem duplicar dados.** A tabela tem chave primária (`serie`, `data`) e a carga usa `ON CONFLICT DO UPDATE`. Rodar o DAG duas vezes atualiza as linhas e não cria repetidas. Foi testado: a contagem de linhas permanece igual e `atualizado_em` muda.
- **Janela de datas, e não "últimos N valores".** A série da meta Selic traz datas futuras (a meta vale até a próxima reunião do Copom). Por isso a coleta pede um intervalo explícito, dos últimos 30 dias até hoje.
- **Tipos corretos.** A API devolve data e valor como texto. O `transform` converte os dois antes de gravar.
- **Tentativas automáticas.** Em caso de falha da API, cada tarefa tenta de novo até 2 vezes, com 5 minutos de intervalo.
- **Fuso horário.** O agendamento usa `America/Sao_Paulo`.

## Tecnologias

Apache Airflow 3.1 (CeleryExecutor), Python 3.12, PostgreSQL 16, Redis, Docker Compose.

## Como rodar

Requisitos: Docker e Docker Compose.

1. Baixe o `docker-compose.yaml` oficial do Airflow 3.1.0 e crie as pastas e o `.env`:

        curl -LfO 'https://airflow.apache.org/docs/apache-airflow/3.1.0/docker-compose.yaml'
        mkdir -p dags logs plugins config
        echo -e "AIRFLOW_UID=$(id -u)" > .env

2. No `docker-compose.yaml`, desligue os DAGs de exemplo (`AIRFLOW__CORE__LOAD_EXAMPLES: 'false'`) e, se quiser abrir o Postgres só para a máquina local, adicione a porta `127.0.0.1:5433:5432` ao serviço `postgres`.

3. Inicialize e suba os serviços:

        docker compose up airflow-init
        docker compose up -d

4. Crie o banco do projeto e a conexão do Airflow:

        docker compose exec postgres psql -U airflow -d airflow -c "create database cotacoes_db;"
        docker compose exec airflow-scheduler airflow connections add cotacoes_db --conn-type postgres --conn-host postgres --conn-port 5432 --conn-login airflow --conn-password airflow --conn-schema cotacoes_db

5. Coloque `cotacoes_bcb.py` na pasta `dags/`, abra `http://localhost:8080`, ative o DAG `cotacoes_bcb` e clique em **Trigger**.

## Exemplo de consulta

Média e amplitude semanal do dólar:

    select
      date_trunc('week', data)::date as semana,
      round(avg(valor), 4) as media,
      round(max(valor) - min(valor), 4) as amplitude
    from cotacoes
    where serie = 'dolar'
    group by 1
    order by 1;

## Avisos

- Projeto para uso **local**. Usa o usuário e a senha padrão do Compose oficial (`airflow`/`airflow`) e a chave de criptografia vazia, então não deve ser exposto em rede nem usado em produção.
- A semana corrente pode ter poucos dias úteis, e isso reduz a amplitude semanal.

## Fonte dos dados

API de dados abertos do Banco Central do Brasil (SGS): série 1 (dólar americano, venda) e série 432 (meta Selic).
