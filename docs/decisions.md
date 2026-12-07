# Decisões

O porquê das escolhas que o código não deixa óbvio.

## Escopo

- **Grão de município.** É o mais fino que o SENATRAN publica e não custa nada
  manter. Os marts agregam quando precisa.
- **Só carros e comerciais leves**, filtrados pela lista da FIPE (veja
  [pipeline.md](pipeline.md)), porque o dump não tem tipo de veículo.
- **Specs parciais, dito em voz alta.** A potência só existe quando o nome da
  versão na FIPE tem "Ncv" (~48%). Entrego o que as fontes gratuitas dão e
  documento a lacuna.

## Um mês = uma partição

Todas as etapas tratam o mês como unidade. A carga apaga e reinsere um
`mes_referencia`, os marts substituem meses inteiros e o BigQuery particiona
por mês. Recarregar um mês é idempotente de ponta a ponta. Não há índice em
`mes_referencia`: a cardinalidade é baixa e ele atrasaria o `COPY` mais do que
ajudaria o delete mensal.

## O raw chega como texto

Tudo no `raw` é string. Converter tipo na carga é decidir o schema antes de
olhar o dado. O staging do dbt faz isso com validação.

## A DAG mensal pergunta qual é o mês mais novo

O SENATRAN publica com atraso variável. Deduzir o mês pela data da execução
apontaria para um mês que ainda não saiu ou pularia um. A DAG pergunta ao CKAN
qual é o mês publicado mais novo e passa esse mês explicitamente para o
download, a carga e o `dbt run --vars`. Rodar de novo refaz o mesmo mês sem
duplicar.

## Parquet como armazenamento frio, PySpark como conversor

Um mês de TXT tem ~1,1 GB. Nos sete meses de 2026 o Parquet ficou **18x
menor** (7,80 GB → 0,43 GB), porque as colunas se repetem muito.

O PySpark é o conversor de produção. Sobre o dump de abril/2026 (22,4 milhões de
linhas):

| | Tempo |
|---|---|
| `to_parquet.py` (pyarrow, leitura do CSV em uma thread) | 105s |
| Spark `local[*]` (28 núcleos) | 20–30s |
| Spark `local[2]` | 72s |

O ganho vem da leitura do CSV em paralelo, não de mágica do Spark. Com dois
núcleos a subida da JVM come quase tudo. Duas lições:

- Forçar um arquivo só com `coalesce(1)` serializou a escrita e deixou o Spark
  mais lento que a linha de base (132s). Mantive a pasta de part-files do Spark
  e fiz o leitor (`pyarrow.dataset`) aceitar os dois formatos.
- Com `DROPMALFORMED`, o `df.count()` não lê as colunas. Então ele nunca
  descartava nada e reportava 0 linhas malformadas. Agora conto o que foi de
  fato gravado.

Os dois conversores gravam num caminho temporário e trocam no fim, tiram
espaços dos valores e abortam acima de 0,5% de linhas malformadas. Uma
conversão quebrada nunca substitui um Parquet bom, e o limite vale tanto para
mês vindo de TXT quanto de Parquet.

O `to_parquet.py` continua como alternativa sem JVM e como linha de base do
benchmark.

## Downloads retomáveis

O portal aceita `Range` e responde `206`. Os meses de 265 MB de 2018–2019 caem
a cada ~100 MB, então recomeçar do zero nunca terminava. Retomar terminou
(56 → 111 → 168 → 266 MB). A primeira tentativa sempre começa limpa, porque um
download parcial antigo pode ser de uma versão anterior do arquivo.

## 2020 é o piso

Os zips anuais trazem `.mdb` (2013–14), `.rar` (2015–17) e `.accdb` (2018–19).
Tentei ler o `.accdb` de 2 GB de janeiro/2019: o `access-parser` usou 5,8 GB de
RAM sem terminar, e o ODBC não expõe a tabela de dados com nome de GUID. A
próxima tentativa deve ser o `mdb-export` do mdbtools no Linux.

## Backfill um mês por vez

31 meses no `raw` dariam mais de 60 GB. O `backfill.py` carrega um mês, roda os
marts daquele mês e depois tira o mês do `raw`. O pico de disco é um mês e os
marts guardam o histórico. Por isso o `mart_frota_municipio` recusa um
`--full-refresh` simples: refazer a partir de um `raw` esvaziado apagaria o
histórico.

## SQL entre dialetos

A primeira execução real no BigQuery falhou em sintaxe que só existe no
Postgres: `unaccent`, flags de regex, `~`, `regexp_match(...)[1]`,
`percentile_cont ... within group`, `filter (where ...)`, `::numeric`. Cada
diferença agora vive numa macro com um ramo por dialeto
(`macros/norm_txt.sql`). Duas correções vieram da auditoria:

- O Postgres lê `\b` como backspace, não como fronteira de palavra, então
  `ev\b` nunca casava. O combustível agora é casado no nome normalizado
  (`' EV '`), igual nos dois bancos.
- O `model_base` transformava HR-V, WR-V e ZR-V em "CRV". Agora ele junta os
  tokens de novo (`HR V` → `HRV`). Os dois casos têm teste unitário.

## Duplicação no de-para

O `de_para_marca` tem chaves que colidem depois da normalização
(`M.BENZ`/`M BENZ`). O join duplicava essas linhas (23,2 milhões contra 22,4
milhões no `stg_frota`). Só não chegou aos totais porque a Mercedes-Benz não
passa no filtro da FIPE. O join agora usa uma view `distinct` do seed, e um
teste falha se duas chaves colidirem em marcas diferentes.

## BigQuery Sandbox

Projeto real, sem faturamento. Dois limites: partições com mais de 60 dias são
apagadas (os marts históricos ficam vazios) e não existe `DELETE`. As views
batem com o Postgres linha a linha, o que prova o SQL. Os marts vazios são
limite do nível gratuito. O teste `assert_meses_do_raw_nos_marts` deixa isso
visível em vez de passar sem testar nada.

## Por que dbt

A normalização era em pandas. No dbt ela virou SQL versionado, com linhagem e
testes sobre as premissas.
