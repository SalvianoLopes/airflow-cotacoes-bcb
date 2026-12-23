from datetime import timedelta

import pendulum
import requests

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task

TZ = "America/Sao_Paulo"
CONN_ID = "cotacoes_db"
SERIES = {"dolar": 1, "selic": 432}
URL = "https://api.bcb.gov.br/dados/serie/bcdata.sgs.{codigo}/dados"
JANELA_DIAS = 30


@dag(
    dag_id="cotacoes_bcb",
    start_date=pendulum.datetime(2026, 12, 1, tz=TZ),
    schedule="0 19 * * 1-5",
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(minutes=5)},
    tags=["bcb", "cotacoes"],
)
def cotacoes_bcb():

    @task
    def create_table():
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        hook.run(
            """
            CREATE TABLE IF NOT EXISTS cotacoes (
                serie TEXT NOT NULL,
                data DATE NOT NULL,
                valor NUMERIC(12, 4) NOT NULL,
                atualizado_em TIMESTAMPTZ DEFAULT now(),
                PRIMARY KEY (serie, data)
            );
            """
        )

    @task
    def extract():
        hoje = pendulum.now(TZ)
        inicio = hoje.subtract(days=JANELA_DIAS)
        brutos = {}
        for nome, codigo in SERIES.items():
            resposta = requests.get(
                URL.format(codigo=codigo),
                params={
                    "formato": "json",
                    "dataInicial": inicio.format("DD/MM/YYYY"),
                    "dataFinal": hoje.format("DD/MM/YYYY"),
                },
                timeout=30,
            )
            resposta.raise_for_status()
            brutos[nome] = resposta.json()
        return brutos

    @task
    def transform(brutos):
        linhas = []
        for nome, registros in brutos.items():
            for item in registros:
                data = pendulum.from_format(item["data"], "DD/MM/YYYY").date()
                linhas.append([nome, data.isoformat(), float(item["valor"])])
        return linhas

    @task
    def load(linhas):
        hook = PostgresHook(postgres_conn_id=CONN_ID)
        sql = """
            INSERT INTO cotacoes (serie, data, valor)
            VALUES (%s, %s, %s)
            ON CONFLICT (serie, data)
            DO UPDATE SET valor = EXCLUDED.valor, atualizado_em = now();
        """
        conn = hook.get_conn()
        try:
            with conn, conn.cursor() as cur:
                cur.executemany(sql, linhas)
        finally:
            conn.close()
        return len(linhas)

    criar = create_table()
    brutos = extract()
    linhas = transform(brutos)
    load(linhas)
    criar >> brutos


cotacoes_bcb()
