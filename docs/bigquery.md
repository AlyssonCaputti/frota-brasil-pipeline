# BigQuery

Os mesmos modelos do dbt, outro destino. No BigQuery os marts são
particionados por mês (`mes_data`) e clusterizados por `marca, modelo_base`. No
Postgres essas configs não fazem nada. A config compartilhada fica em
`macros/config_mart_mensal.sql`.

## Como rodar

```bash
pip install -r requirements-bigquery.txt
gcloud auth application-default login
export GCP_PROJECT=my-project

python -m pipeline.load_bq --mes abril_2026     # Parquet -> raw.frota_municipio
cd dbt && dbt seed --target bq && dbt run --target bq && dbt test --target bq
```

O `load_bq` segue o contrato do Postgres: tudo como texto, apaga o mês e grava
de novo com load jobs (gratuitos). No Sandbox o `DELETE` falha, então dá para
carregar um mês uma vez mas não recarregar.

A CI roda `dbt parse --target bq`, então config que o BigQuery recusa quebra o
build.

## O que uma execução real mostrou

Num projeto Sandbox com abril/2026, as views batem com o Postgres linha a linha
(22.423.952 / 7.366 / 991 / 13.024.622). Os marts particionados ficam vazios,
porque o Sandbox apaga partições com mais de 60 dias. Com uma data de partição
recente o mesmo DDL preenche normalmente. O `assert_meses_do_raw_nos_marts`
falha nessa situação, que é o resultado honesto.

## Por que particionar por mês

O on-demand cobra os bytes lógicos das colunas lidas, dentro das partições que
o `WHERE` mantém. O `python -m pipeline.dimensiona_bq` mede isso no Parquet
real:

```
frota_municipio_abril_2026.parquet: 22,423,952 linhas
  66 MB em disco -> 1264 MB lógicos
  histórico de 36 meses: 45.5 GB lógicos
```

A diferença de 19x entre disco e bytes cobrados é a armadilha. Dimensionar pelo
tamanho do arquivo subestimaria a conta em vinte vezes.

| Consulta (36 meses de histórico) | Sem partição | Partição por mês |
|---|---|---|
| Frota nacional por marca, 1 mês | 20,3 GB | 0,6 GB (−97%) |
| Ranking de municípios, 1 mês | 30,7 GB | 0,9 GB (−97%) |
| Uma marca ao longo de 3 anos | 20,3 GB | 20,3 GB |

O mês é a chave porque já é a unidade de toda carga.

## Por que clusterizar por marca

A partição não ajuda em nada numa marca ao longo de todo o histórico. O cluster
por `marca` poda blocos até mais ou menos a fatia de linhas da marca. A maior
(VW, 14,7%) cai de 20,3 GB para 3,0 GB. A marca mediana fica abaixo de 0,01%.
O `modelo_base` vem em segundo porque filtro de marca costuma vir seguido de
modelo.

## Vale a pena?

Por consulta, não: uma varredura completa de três anos custa US$ 0,26. Atrás de
um dashboard rodando a mesma consulta de um mês 1.000 vezes por dia, são **US$
96/mês em vez de US$ 3.457/mês**, por poucas linhas de config.

Ressalvas: o Parquet é uma aproximação do Capacitor (as proporções se mantêm,
os bytes absolutos variam). Há um mínimo de 10 MB por tabela. US$ 6,25/TiB é
um piso (`southamerica-east1` custa mais). Os 36 meses são um mês
extrapolado.
