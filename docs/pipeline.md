# Por dentro do pipeline

## Mapa do código

| Módulo | O que faz |
|---|---|
| `pipeline/mes.py` | `Mes`, o mês de referência (`abril_2026`), ordenado no tempo |
| `pipeline/arquivos.py` | onde ficam os arquivos de cada mês, leitor do TXT, limite de linhas malformadas |
| `pipeline/download_senatran.py` | consulta ao CKAN, download retomável, `--ultimo` |
| `pipeline/to_parquet_spark.py` | TXT → Parquet (produção); `to_parquet.py` é a alternativa sem JVM |
| `pipeline/load_frota.py` / `load_fipe.py` | `COPY` no schema `raw` do Postgres |
| `pipeline/load_bq.py` | o mesmo contrato, no BigQuery |
| `pipeline/backfill.py` | vários anos, um mês por vez no `raw` |
| `pipeline/dimensiona_bq.py` | custo por consulta no BigQuery, medido no Parquet |

Falhas esperadas (arquivo faltando, layout quebrado) levantam `ErroPipeline`. A
CLI mostra a mensagem e sai com 1. Qualquer outra coisa é bug e mantém o
traceback.

## Linhagem no dbt

```
raw.frota_municipio ─> stg_frota ──────────────────┐
raw.fipe_versoes ───> stg_fipe ─> int_fipe_specs ──┼─> int_frota_carros ─> mart_frota_municipio ─> mart_consolidada
seed de_para_marca ─────────────────────────────────┘
```

## Normalização

O `Marca Modelo` do SENATRAN é texto livre digitado no emplacamento:

- `VW/GOL`, `VOLKS/GOL`, `VOLKSWAGEN/GOL`: um carro com três grafias → seed `de_para_marca`.
- `I/TOYOTA COROLLA`: `I/` quer dizer importado. A marca é o token seguinte.
- `HR-V`, `T-Cross`: a normalização separa (`HR V`) e o `model_base` junta de novo (`HRV`).
- `CITY Sedan EX 1.5 Flex` → `CITY`, a chave do join com a FIPE.

A FIPE não tem campo de motor, combustível ou potência. Por isso o `stg_fipe`
lê o nome da versão. O combustível é casado pelo nome sem acento, então
`(Elétrico)` e `(Híbrido)` entram na conta.

## Filtro de carros

O dump não tem tipo de veículo. O `int_frota_carros` fica só com os pares
`(marca, model_base)` que existem no catálogo de **carros** da FIPE. Motos,
caminhões e ônibus saem, inclusive motos de montadoras de carro (Honda CG sai,
Honda Civic fica).

## Marts incrementais

Os dois marts são incrementais por mês (`unique_key = mes_referencia`). Os
meses que cada execução mexe:

| Execução | Meses |
|---|---|
| `dbt run --vars '{meses: ["maio_2026"]}'` | exatamente esses (a DAG e o backfill usam assim) |
| `dbt run` | os meses que ainda não estão no mart |
| primeira execução | todos |

O `mart_frota_municipio` guarda o histórico e ignora `--full-refresh`, a não
ser que você passe também `--vars '{rebuild_historico: true}'`. Depois de um
backfill o `raw` já não tem os meses antigos. Para recalcular as specs do
histórico com um catálogo novo da FIPE, refaça só o mart consolidado:
`dbt run --select mart_consolidada --full-refresh`.

## Testes

- **Testes unitários** (`models/staging/_staging.yml`): leitura do `model_base`
  e do combustível em entradas fixas (HR-V, T-Cross, `(Elétrico)`...). Não
  precisa de dado.
- **Testes de schema** nos marts: not null, faixas de valor, grão único.
- `assert_meses_do_raw_nos_marts`: todo mês do `raw` chegou aos marts. Pega mart
  vazio e mês que o incremental pulou.
- `assert_cobertura_specs`: cobertura de combustível ponderada pela frota ≥ 70%,
  por mês.
- `assert_de_para_marca_sem_colisao`: as chaves do seed não podem colidir em
  marcas diferentes.
- **pytest** (`tests/`): busca de arquivos, os dois conversores na mesma
  fixture, carga idempotente com rollback, retries, loader do BigQuery com
  cliente falso.
