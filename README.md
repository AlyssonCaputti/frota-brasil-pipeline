# frota-brasil-pipeline

![ci](https://github.com/AlyssonCaputti/frota-brasil-pipeline/actions/workflows/ci.yml/badge.svg)

Cruzo a frota de veículos registrada no Brasil (SENATRAN) com o catálogo
técnico da FIPE para responder, por **marca / modelo / ano / município / mês**:
quantos carros estão rodando, e com qual motor, combustível e potência.

Só carros e comerciais leves. Todas as fontes são públicas e gratuitas.

## Como funciona

```
SENATRAN (CKAN) ─> download ─> Parquet (PySpark) ─┐
FIPE API ──────────────────────────────────────────┤
                                                    ├─> raw (Postgres ou BigQuery)
                                                    └─> dbt: staging ─> intermediate ─> marts
Airflow, mensal: último mês publicado ─> carga ─> dbt run (daquele mês) ─> dbt test
```

| Camada | O que uso | Observações |
|---|---|---|
| Extração | Python + requests | Acha a URL do mês pela API do CKAN e retoma downloads interrompidos |
| Armazenamento frio | PySpark → Parquet | 18x menor que o TXT; aborta se mais de 0,5% das linhas vierem malformadas |
| Carga | `COPY` no Postgres / load jobs no BigQuery | Um mês por transação, recarregar é idempotente |
| Transformação | dbt 1.8 | O mesmo SQL no Postgres e no BigQuery; as diferenças de dialeto ficam em macros |
| Qualidade | testes do dbt + testes unitários, pytest, ruff, mypy | Tudo roda no CI |
| Agendamento | Airflow | Dia fixo todo mês, pega o mês mais novo que o SENATRAN publicou |

## Como rodar

Com a amostra (75 mil linhas, sem download):

```bash
cp .env.example .env               # USE_SAMPLE=1
pip install -r requirements.txt
make pipeline                       # postgres + load + dbt run + dbt test
```

Depois:

```sql
select marca, modelo_base, ano, qtd_veiculos, combustiveis, potencia_cv_mediana
from analytics_marts.mart_consolidada
order by qtd_veiculos desc
limit 20;
```

Com dados reais, defina `USE_SAMPLE=0` e rode:

```bash
pip install -r requirements-pyspark.txt              # precisa de Java 8/11/17
python -m pipeline.download_senatran --ultimo --parquet
python -m pipeline.load_frota --mes julho_2026
python -m pipeline.load_fipe --atualizar
make dbt test
```

`make help` lista tudo: um ano inteiro (`make year ANO=2026`), vários anos
sem encher o disco (`make backfill ANOS="2024 2025"`), lint e testes
(`make check`).

## Agendamento mensal

A DAG roda num dia fixo (`FROTA_CRON`, padrão `0 6 15 * *`, dia 15 às 06:00).
O SENATRAN publica com atraso variável, então eu não deduzo o mês pela data:
pergunto ao CKAN qual é o mais novo, baixo, carrego e rodo o dbt só daquele mês.
Se o mês já tinha sido carregado, tudo é refeito sem duplicar. Detalhes em
[airflow/README.md](airflow/README.md).

## Números (abril/2026, dump completo)

| | |
|---|---|
| Linhas no dump | 22,4 milhões (133,8 milhões de veículos) |
| Classificados como carro / comercial leve | 77,1 milhões de veículos, 93,0% do total oficial |
| Cobertura de combustível / motor, ponderada pela frota | 86,3% |
| Cobertura de potência | 48% (a FIPE só tem quando o nome da versão diz "Ncv") |
| TXT → Parquet, 7 meses de 2026 | 7,80 GB → 0,43 GB |

## Limites que conheço

- **Potência em 48%.** Ela só existe no nome da versão da FIPE, em texto livre.
- **`modelo_base` é uma heurística**: o primeiro token canônico do nome do modelo.
  Serve para contar frota, não para detalhar versão.
- **2020 é o piso.** Os anos anteriores vêm em arquivos Access/RAR que eu não leio.
- **BigQuery Sandbox** expira partições depois de 60 dias e não tem `DELETE`, então
  os meses históricos só ficam num projeto com faturamento.

## Documentação

- [docs/pipeline.md](docs/pipeline.md): linhagem, regras de normalização, testes
- [docs/decisions.md](docs/decisions.md): o porquê das escolhas que não são óbvias
- [docs/bigquery.md](docs/bigquery.md): particionamento, clustering e quanto custa
- [docs/sources.md](docs/sources.md): de onde vêm os dados

Licença MIT. Os dados do SENATRAN e da FIPE pertencem às suas fontes; o repositório
só traz uma amostra pequena.
