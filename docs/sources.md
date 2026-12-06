# Fontes de dados

## 1. SENATRAN — contagem da frota

Portal: `dados.transportes.gov.br` (CKAN).

- Id do dataset: `registro-nacional-de-veiculos-automotores-renavam`
- Recurso usado: `i_frota_por_uf_municipio_marca_e_modelo_ano_abril_2026.zip`
  - zip de 128 MB -> TXT de ~1,14 GB
  - UTF-8, separador `;`, ~22,4 milhões de linhas, 133,8 milhões de veículos
  - colunas: `UF | Município | Marca Modelo | Ano Fabricação Veículo CRV | Qtd. Veículos`

A URL do arquivo muda todo mês, então eu descubro ela pelo CKAN
(`package_show`), que lista todos os meses publicados numa chamada só:

```
GET https://dados.transportes.gov.br/api/3/action/package_show?id=registro-nacional-de-veiculos-automotores-renavam
```

### Arquivo de validação

O `Frota_por_uf_e_tipo_de_veiculo_Abril_2026.xlsx` (frota por UF e tipo de
veículo) serve para conferir a cobertura total da frota de veículos leves
classificada.

## 2. FIPE — ficha técnica

API gratuita (parallelum): `https://parallelum.com.br/fipe/api/v1/carros`

Traz marca -> modelo -> versão. Motor, combustível e potência saem do texto do
nome da versão (a FIPE não expõe esses campos separados). São ~107 marcas e
~7,3 mil versões.

> O SENATRAN não publica ficha técnica por modelo. A FIPE não publica contagem
> de frota. O projeto existe para juntar as duas.

## 3. Medida de roda e pneu

`jantes-e-pneus.com/size/{brand}/{model}/{year}/` — medida original de roda e
pneu. Tem proteção contra robô (403/405/429 em rajadas), então a cobertura é
parcial. Não faz parte do fluxo principal do dbt.
