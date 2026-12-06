# Dados de amostra

Ficam no repositório para o pipeline rodar sem o download completo de 1,2 GB.

## `senatran_frota_sample.csv`

~75 mil linhas amostradas do dump real de municípios do SENATRAN de abril/2026
(uma linha a cada N ao longo do arquivo, então as 27 UFs aparecem). Mesmo
schema e a mesma bagunça do original, inclusive algumas linhas `Sem Informação`
nas colunas de UF e ano, que o pipeline precisa tratar.

## `fipe_catalogo.json`

Resposta em cache do catálogo de marcas, modelos e versões da FIPE (saída real
da API). É a fonte offline do extrator da FIPE quando `USE_SAMPLE=1`.
