# Airflow

Opcional: tudo também roda na mão. A DAG é o agendamento mensal.

## Fluxo

```
ultimo_mes ─> baixar ──────────┐
preparar_banco ─> carregar_frota ─┐
              └─> carregar_fipe ──┴─> dbt_run (só o mês) ─> dbt_test
```

- **Quando:** `FROTA_CRON`, padrão `0 6 15 * *` (dia 15, às 06:00). Dá para
  trocar por qualquer cron, por exemplo `0 3 5 * *` para o dia 5 às 03:00.
- **Qual mês:** o mais novo que o SENATRAN publicou, perguntado ao CKAN na hora
  da execução. Se ele já estiver carregado, a execução refaz sem duplicar.
- **FIPE:** baixada de novo a cada execução. Se a API estiver fora, uso o
  último catálogo em cache.
- `catchup=False`: meses antigos passam pelo `make backfill`, não pelo
  agendador.

## Rodar localmente

O Airflow não roda nativo no Windows. Use WSL ou Docker.

```bash
export AIRFLOW_HOME="$(pwd)/airflow/airflow_home"
export AIRFLOW__CORE__DAGS_FOLDER="$(pwd)/airflow/dags"
export PROJECT_ROOT="$(pwd)" PYTHONPATH="$(pwd)" USE_SAMPLE=0

pip install -r requirements-airflow.txt   # veja a nota sobre constraints no arquivo
airflow standalone
```

Abra http://localhost:8080, ligue a `frota_brasil` e dispare.
