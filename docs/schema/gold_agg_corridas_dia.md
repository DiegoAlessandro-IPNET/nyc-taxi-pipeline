# Gold: `diego_gold.agg_corridas_dia`

Tabela agregada que serve de base para as consultas obrigatórias do dashboard (Q2, Q3, Q4 e Q6). O Looker Studio lê só o gold.

O SQL fica em [`transformations/gold/agg_corridas_dia.sql`](../../transformations/gold/agg_corridas_dia.sql), e as consultas em [`transformations/queries/`](../../transformations/queries/).

## Período

O gold aceita **qualquer mês do escopo** (2011-01 em diante). Nenhum SQL do gold filtra período: entra tudo o que foi carregado, e quem escolhe o período é o Looker. O padrão da apresentação é **2022**.
- **Filtro do dashboard:** por `data_referencia`, nas [tabelas de consumo](#tabelas-de-consumo).
- **Respostas estáveis:** com o filtro em 2022, as respostas não mudam quando outros meses são carregados.
- **Corridas com data errada:** os arquivos de 2022 têm 561 corridas com embarque fora de 2022 (1.464 fora do mês do arquivo). Elas entram no gold. `data_referencia` as mantém no mês do arquivo.
- **Nas consultas** de `transformations/queries/`, o período vem de `consulta_inicio`/`consulta_fim` (`PARAMETROS_CONSULTA` em [`ingestion/parametros_gold.py`](../../ingestion/parametros_gold.py)). Para outro período: `python -m ingestion.sql <consulta> --periodo 2019-01 2019-12`.

## Grão e colunas

Uma linha por **mês do arquivo (`mes_referencia`) × dia do embarque × `payment_type` × `do_location_id`**. O mês está no grão para a carga incremental: o arquivo de um mês traz algumas corridas de dias de outros meses, e só o `dia` não diz de que arquivo elas vieram. O gold **não descarta corridas**: Q2, Q3 e Q6 usam todas as corridas, e a regra de corrida válida só serve para contar as inválidas (Q4).

| Coluna | Tipo | Conteúdo |
|---|---|---|
| `mes_referencia` | DATE | Mês do arquivo (1º dia), como na silver. Chave da carga incremental. |
| `dia` | DATE | `DATE(pickup_datetime)`. Cluster. |
| `payment_type` | INT64 | Código da forma de pagamento. `NULL` forma um grupo próprio. |
| `do_location_id` | INT64 | Zona TLC de desembarque. |
| `do_borough`, `do_zone` | STRING | Distrito e nome da zona de desembarque. Dependem só de `do_location_id`, então não mudam o grão. Estão aqui para que as consultas e o Looker não precisem ler o bronze. |
| `corridas` | INT64 | `COUNT(*)` |
| `soma_total_amount`, `qtd_total_amount` | FLOAT64, INT64 | `SUM(total_amount)` e `COUNT(total_amount)` |
| `soma_trip_distance`, `qtd_trip_distance` | FLOAT64, INT64 | `SUM(trip_distance)` e `COUNT(trip_distance)` |
| `corridas_invalidas` | INT64 | Corridas que falham pelo menos uma condição. Cada corrida conta uma vez. |
| `falha_distancia`, `falha_valor`, `falha_ordem`, `falha_duracao`, `falha_origem`, `falha_destino` | INT64 | Corridas que falham cada condição. Uma corrida com várias falhas entra em cada contagem. |

**Médias:**
- A média é `SUM(soma_x) / SUM(qtd_x)`, e não `/ SUM(corridas)`. O `AVG` da silver ignora `NULL`, e as colunas `qtd_*` permitem refazer a mesma conta.
- Somas e contagens podem ser somadas em qualquer recorte (dia, mês, zona, pagamento), mas médias não.

**Zonas:**
- Agrupe pelo `do_location_id`, e não pelo nome, porque o lookup da TLC repete nomes: `Corona` aparece em 56 e 57, e `Governor's Island/Ellis Island/Liberty Island` aparece em 103, 104 e 105.
- 264 (`Unknown`) e 265 (`Outside of NYC`) não são zonas de NYC.

## Regra de corrida válida

Definida no enunciado e usada só quando a questão pede (hoje, a Q4). Uma corrida é **válida** se cumpre as seis condições:

| # | Condição | Válida se | Contagem de falha |
|---|---|---|---|
| 1 | distância | `trip_distance > 0` | `falha_distancia` |
| 2 | valor | `total_amount > 0` | `falha_valor` |
| 3 | ordem | `dropoff_datetime > pickup_datetime` | `falha_ordem` |
| 4 | duração | entre 60 e 10800 segundos, inclusive | `falha_duracao` |
| 5 | origem | `pu_location_id` entre 1 e 263, inclusive | `falha_origem` |
| 6 | destino | `do_location_id` entre 1 e 263, inclusive | `falha_destino` |

- **Valor `NULL`** numa condição conta como falha. Em 2022, essas colunas não têm nulos.
- **As condições são contadas em separado.** Uma corrida com dropoff antes do pickup, ou igual a ele, falha as condições 3 e 4: a duração fica abaixo de 60 s.
- **Duração por `DATETIME_ADD`:** o `dropoff` tem de ficar entre `pickup + 60 s` e `pickup + 10800 s`. O `DATETIME_DIFF(..., SECOND)` conta viradas de segundo e ignoraria frações. Em 2022 não há frações.
- **Sem limites de distância ou de valor:** o enunciado não os tem. Corridas com distância ou valor absurdos continuam válidas.
- **Os limites ficam num lugar só:** o dicionário `PARAMETROS_GOLD` em [`ingestion/parametros_gold.py`](../../ingestion/parametros_gold.py). O `ingestion/sql.py` os coloca no SQL como `${regra_*}`. O mesmo dicionário serve ao SQL do gold e às consultas de referência na silver, e valida os tipos: um número que não é número não chega ao SQL.

**Por que a regra fica no gold, e não na silver:**
- **Mudar um limite sai barato:** editar uma linha e reconstruir o gold, que lê uns 4 GB da silver, cerca de US$ 0,02. A silver não muda de schema nem precisa ser reprocessada.
- **É uma regra de negócio** destas consultas, e o lugar dela é a camada de negócio. A silver continua só padronizando os dados.

**Diferença para `flag_qualidade` da silver:**
- A `flag_qualidade` continua na silver. Ela registra o **primeiro problema técnico** de cada linha (ver [`silver_yellow_trips.md`](silver_yellow_trips.md#flag-de-qualidade)) e alimenta `linhas_descartadas` no log.
- O gold **não usa** a `flag_qualidade`. As duas medem coisas diferentes:
  - `FORA_DO_MES` só existe na flag.
  - `VALOR_NEGATIVO` olha as 10 colunas em USD, e a regra só olha `total_amount > 0`.
  - A regra tem limite de duração e de faixa de LocationID, e a flag não tem.
  - A flag aceita horários iguais e `total_amount` igual a 0, e a regra não.
- **A flag não é a regra de corrida válida:** em 2022, 849.633 corridas com flag `OK` são inválidas, e 1.155 com outra flag são válidas (contado nos Parquet da TLC).

## Como mudar um limite da regra

1. Editar `PARAMETROS_GOLD` em `ingestion/parametros_gold.py`. O comentário de cada chave diz o que ela controla. A duração é em segundos inteiros.
2. Rodar `pytest`. O teste `test_valores_padrao_da_entrega` falha de propósito, como lembrete de atualizar esta página.
3. Reconstruir o gold (abaixo) e atualizar esta página.

Mudar o período não exige nada disso: o gold não depende dele.

## Como montar

É preciso ter `roles/bigquery.jobUser` e a silver carregada. Há duas formas, e rodar qualquer uma de novo **não duplica**:

| Forma | Quando | O que faz | Leitura da silver |
|---|---|---|---|
| **Incremental** (padrão do `main`) | carga normal, qualquer mês de 2011 em diante | `DELETE` + `INSERT` só dos meses carregados, numa transação | uns 93 bytes por corrida (2022-01: 0,2 GiB; 2019-01: 0,7 GiB) |
| **Completa** (`--gold-completo`) | 1ª montagem, mudança de regra ou de schema | `CREATE OR REPLACE TABLE`, atômico, com todos os meses da silver | 3,44 GiB com 2022 |

- **Uma fonte só:** o SQL incremental é gerado por [`ingestion/gold_sql.py`](../../ingestion/gold_sql.py) a partir do `SELECT` de `agg_corridas_dia.sql`. Só o filtro de meses muda (os testes conferem).
- **Meses que entram:** os que terminaram com `SUCESSO` na execução. Um mês com `FALHA` mantém no gold a versão anterior. 2009 e 2010 são recusados.
- **Conferência antes do incremental:** a carga lê os metadados da tabela (sem custo) e recusa se ela não existe, se tem outro schema ou se o label `parametros` é diferente. O label é um resumo da regra; o período não entra. Assim não ficam na mesma tabela meses contados com regras diferentes. A mensagem pede `--gold-completo`; a carga nunca cai sozinha na reconstrução completa, que é cara.
- **Teto de 10 GB por consulta:** cabem umas 115 milhões de corridas, quase três anos como 2022. Acima disso, o BigQuery recusa sem cobrar. Para um backfill maior, carregar com `--skip-gold` e rodar `--atualizar-gold` em blocos de meses, ou subir `TETO_BYTES_GOLD`. A cota diária de consulta pode recusar antes.
- **Sem expiração:** a tabela nasce com `expiration_timestamp = NULL`, e o incremental não a recria.
- **Sem partição:** a tabela é pequena, com algumas centenas de milhares de linhas (dezenas de MB). Por isso, também não sofre com a expiração de partições. O `DELETE` de um mês lê a tabela toda, o que custa dezenas de MB.

Refazer o gold de meses que já estão na silver, sem baixar nada (ex.: o gold falhou no fim da carga):

```bash
python -m ingestion.gold_sql --mes 2022-01 | bq query --use_legacy_sql=false --location=us-central1 --dry_run
python -m ingestion.bigquery_load --atualizar-gold 2022-01   # e, em seguida, o consumo
```

Reconstrução completa pelo SQL:

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_SILVER=diego_silver BQ_DATASET_GOLD=diego_gold
python -m ingestion.sql transformations/gold/agg_corridas_dia.sql \
  | bq query --use_legacy_sql=false --location=us-central1 --dry_run   # confere a sintaxe e estima os bytes
python -m ingestion.sql transformations/gold/agg_corridas_dia.sql \
  | bq query --use_legacy_sql=false --location=us-central1
bq show --format=prettyjson lab-da-academy:diego_gold.agg_corridas_dia | grep -iE 'expiration|clustering' -A2
```

**Migração do label (uma vez, pendente).** O gold montado até 02/12/2026 tem o label antigo, que incluía o período (`225c0b6e16f7`). Os dados já estão certos: a regra e o schema não mudaram, e a silver só tem 2022. Por isso **não é preciso `--gold-completo`**; basta trocar o label, o que não mexe nos dados. Até lá, o incremental e o consumo recusam a tabela. O `ASSERT` impede a troca num gold montado com outra regra.

```bash
python -m ingestion.sql transformations/migracoes/gold_label_so_regra.sql \
  | bq query --use_legacy_sql=false --location=us-central1   # 10 MB (o mínimo, pela leitura de INFORMATION_SCHEMA)
```

| Caminho | Cota de consulta |
|---|---|
| Migração do label + `--atualizar-consumo` | ~0,08 GiB |
| `--gold-completo` só com 2022 na silver | 3,44 GiB + consumo |
| `--gold-completo` com 2022 e 2019-01 | ~4,1 GiB + consumo |

No pipeline, o `ingestion/main.py` atualiza o gold uma vez no fim da execução, se algum mês deu certo. Para pular, use `--skip-gold`; o backfill usa essa opção para rodar o `--dry_run` acima com a silver completa antes de montar o gold.

**Conferir uma carga incremental:** [`transformations/validacao/gold_por_mes.sql`](../../transformations/validacao/gold_por_mes.sql) dá linhas, somas e uma impressão digital de cada mês. Rodar antes e depois: o mês refeito tem de ter os mesmos números, e os outros, a mesma `impressao_exata`.

## Consultas

As consultas obrigatórias leem as tabelas de consumo com um período, como o Looker faz. Cada uma tem um par em `transformations/queries/silver/`, com a mesma pergunta respondida direto na silver. O par serve ao teste e mostra quanto o gold economiza:
- cada consulta no consumo lê poucos MB (o BigQuery cobra no mínimo 10 MB por consulta);
- cada referência na silver lê de 1 a 2,2 GB em 2022 (a Q2 lê só o mês do dia).

| Arquivo | Pergunta | Cálculo |
|---|---|---|
| `q2_um_dia.sql` | 15/01/2022: corridas, soma de `total_amount`, média de `trip_distance` (todas as corridas) | `data_referencia` = o dia; média = `SUM(soma_trip_distance) / SUM(qtd_trip_distance)` |
| `q3_por_pagamento.sql` | Por `payment_type` não nulo: corridas, soma e ticket médio (`AVG(total_amount)`), da maior para a menor quantidade | ticket = `SUM(soma_total_amount) / SUM(qtd_total_amount)`; empate desfeito por `payment_type` |
| `q4_corridas_invalidas.sql` | Inválidas (corridas distintas) e falhas de cada condição, numa linha | soma de `corridas_invalidas` e das seis `falha_*` |
| `q6_destinos.sql` | 5 zonas de destino com mais corridas, sem 264 e 265: zona, borough e quantidade | agrupa por `do_location_id`; empate desfeito pelo ID |

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_GOLD=diego_gold
python -m ingestion.sql transformations/queries/q3_por_pagamento.sql | bq query --use_legacy_sql=false --location=us-central1   # 2022
python -m ingestion.sql transformations/queries/q3_por_pagamento.sql --periodo 2019-01 2019-01 | bq query --use_legacy_sql=false --location=us-central1
```

## Tabelas de consumo

Uma tabela por consulta obrigatória, com **uma linha por dia** (e por dimensão da pergunta) e **só somas e contagens**. O Looker filtra o período e calcula médias, percentuais e rankings a partir delas; esses valores prontos não poderiam ser somados entre dias. Os campos calculados estão no [README](../../README.md#dashboard-no-looker-studio). Os SQL ficam em [`transformations/gold/consumo/`](../../transformations/gold/consumo/):

| Tabela em `diego_gold` | Uma linha por | Medidas | Linhas em 2022 |
|---|---|---|---:|
| `agg_q2_um_dia` | `data_referencia` | `corridas`, `soma_total_amount`, `soma_trip_distance`, `qtd_trip_distance` | 365 |
| `agg_q3_por_pagamento` | `data_referencia`, `payment_type` (não nulo) | `corridas`, `soma_total_amount`, `qtd_total_amount` | 1.829 |
| `agg_q4_corridas_invalidas` | `data_referencia` | `corridas`, `corridas_invalidas`, as seis `falha_*` | 365 |
| `agg_q6_destinos` | `data_referencia`, `do_location_id` (sem 264 e 265), com `zona` e `borough` | `corridas` | 90.603 |

**`data_referencia`** é o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês:
- **Por que não o `dia` cru:** filtrar `dia` em 2022 perderia as 561 corridas dos arquivos de 2022 com data de outro ano, e a Q4 daria 1.656.823 em vez de 1.657.120. Além disso, um arquivo de outro ano com data errada em 2022 mudaria as respostas.
- **Com ela,** um período de meses inteiros dá exatamente os números de `mes_referencia`, e um período de dias também funciona.
- **Limite:** o 1º dia de cada mês recebe as poucas corridas com data errada do arquivo (de 46 a 512 por mês em 2022).
- **Q2:** as 88.704 corridas de 15/01/2022 estão todas no arquivo de 2022-01, então o resultado é o mesmo com o `dia`.

Outras decisões:
- **Só leem o gold** (`agg_corridas_dia`), uns 75 MB no total com 2022. A silver não é lida.
- **Filtros no SQL:** só os que fazem parte da pergunta (`payment_type` não nulo na Q3; sem 264 e 265 na Q6). Nenhum de período.
- **Sem cluster nem partição:** são pequenas, e o BigQuery recusa um `CREATE OR REPLACE` que mude o cluster ou a partição de uma tabela existente.
- **Quando são refeitas:** no fim do `main`, logo depois do gold e só se ele mudou. Com `--skip-gold`, nem o gold nem o consumo mudam. Se o gold falhar, o consumo fica como estava.
- **`CREATE OR REPLACE`:** rodar de novo não duplica, e as tabelas nascem sem expiração.

**Situação no BigQuery em 02/12/2026:** as quatro tabelas ainda têm o formato anterior (a resposta pronta de 2022), criado pela execução `diego-nyc-taxi-pipeline-6jg48` do Cloud Run Job. O formato por dia foi testado localmente e falta recriá-las, depois da migração do label.

Refazer só o consumo:

```bash
python -m ingestion.sql transformations/gold/consumo/agg_q3_por_pagamento.sql \
  | bq query --use_legacy_sql=false --location=us-central1 --dry_run
python -m ingestion.bigquery_load --atualizar-consumo
```

## Testes

**Locais** (`tests/test_gold.py` e `tests/test_parametros_gold.py`, sem GCP). Conferem que:
- a lista de colunas do `CREATE` segue a ordem do `SELECT` (com `CREATE ... AS SELECT` e lista de colunas, o BigQuery casa as colunas pela posição);
- o gold lê só a silver, sem filtro de período, e nenhum SQL do gold ou do consumo tem um ano fixo;
- cada consulta lê só a sua tabela de consumo, e cada referência lê só a silver, com o mesmo período;
- cada consulta e sua referência devolvem as mesmas colunas;
- as seis condições da Q4 na silver têm exatamente o mesmo texto das do gold;
- os parâmetros recusam tipo errado, faixa invertida e chave faltando;
- o SQL incremental apaga e insere os mesmos meses, numa transação, só no gold, e o `SELECT` é o da reconstrução completa (`tests/test_gold_sql.py`);
- a carga incremental recusa tabela ausente, com outro schema ou com outros parâmetros (`tests/test_bigquery_load.py`), e o `main` só troca os meses que deram certo (`tests/test_main.py`);
- cada tabela de consumo escreve só nela mesma, lê só o gold e guarda só somas por dia (`tests/test_consumo.py`).

**Números, sem BigQuery** (`tests/test_periodo.py`, na suíte padrão). O SQL do repositório é traduzido (sqlglot) e executado no DuckDB, sobre dados sintéticos com os problemas dos arquivos da TLC (datas erradas, nulos, zonas com nome repetido). Confere que:
- para qualquer período, as consultas nas tabelas de consumo dão o mesmo que a silver;
- carregar 2011-01, 2019-01, 2023-01 e 2026-06 não muda o filtro em 2022;
- o incremental dá o mesmo que a reconstrução completa, e rodar de novo não duplica.

**Arquivos reais da TLC, sem BigQuery** (`tests/test_periodo_tlc.py`, opcional). A mesma prova sobre os 12 Parquet de 2022: o filtro em 2022 reproduz as respostas da entrega (Q2, Q3, Q4 = 1.657.120 e Q6) e as 316.087 linhas do gold, com e sem 2019-01 carregado. Passou em 02/12/2026. Como baixar os arquivos está no início do teste:

```bash
TLC_PARQUET=<pasta> pytest -m tlc
```

O DuckDB não substitui o BigQuery: a sintaxe e os tipos só são conferidos pelo dry-run.

**Comparação no BigQuery** (`tests/test_gold_bigquery.py`). Roda cada consulta no consumo e a sua referência na silver, e compara linha a linha:
- inteiros e textos têm de ser iguais;
- decimais podem diferir em até 1e-9 relativo, porque somas FLOAT64 em ordens diferentes mudam os últimos dígitos.

Também confere que:
- `SUM(corridas)` no gold e no consumo é igual a `COUNT(*)` na silver no período, ou seja, nenhuma corrida se perdeu no `GROUP BY` (grupos com `dia` ou `payment_type` nulos);
- `corridas_invalidas` fica entre a maior `falha_*` e a soma delas.

Como rodar:
- **Fora da suíte padrão:** só roda com `RODAR_TESTES_BIGQUERY=1`.
- **Pré-requisitos:** ADC, `roles/bigquery.jobUser`, as variáveis de ambiente da ingestão, a silver carregada, o gold e o consumo montados.
- **Custo:** o teste só lê dados, no máximo 5,4 GiB da silver (cerca de US$ 0,03) em 2022, ou uns 0,4 GiB com `GOLD_MES=2022-01`, que compara só esse mês. Cada consulta tem limite de 5 GB cobrados (`maximum_bytes_billed`); acima disso, o BigQuery recusa a consulta sem cobrar.

```bash
export GCP_PROJECT_ID=lab-da-academy GCS_BUCKET=diego-nyc-taxi BQ_LOCATION=us-central1 \
  BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver BQ_DATASET_GOLD=diego_gold
RODAR_TESTES_BIGQUERY=1 pytest -m bigquery -v
```

## Tamanho e resultados (montado em 02/12/2026)

- **Silver lida pelo gold:** 2022-01..2022-12, 39.656.098 corridas.
- **Gold:** 316.087 linhas, 47 MiB, sem expiração, cluster em `dia` (reconstruído em 02/12 com `mes_referencia` e a duração do enunciado). `SUM(corridas)` = 39.656.098, igual à silver. 561 corridas têm `dia` fora de 2022.
- **Montagem:** lê 3,44 GiB da silver (10 das 30 colunas), cerca de US$ 0,02.
- **Teste gold × silver no BigQuery:** passou com o gold só de 2022-01 (6 de 6), antes da inclusão de `mes_referencia`, da troca da duração e do consumo por dia. O teste do ano inteiro ainda não foi rodado.
- **Q4 conferida fora do BigQuery:** os sete números são iguais aos contados direto nos 12 Parquet da TLC.
- **Carga incremental validada** (2022-01 refeito duas vezes com `bigquery_load --atualizar-gold`, 0,25 GiB por execução): depois de cada uma, 2022-01 com as mesmas 25.397 linhas, contagens e textos, e somas iguais (tolerância de 1e-9); os outros 11 meses com a mesma `impressao_exata`; total de 316.087 linhas e 39.656.098 corridas, sem chave repetida.

Respostas com o período em 2022 (Q2, Q3 e Q6 rodadas antes da reconstrução; não usam a regra):

| Consulta | Resposta |
|---|---|
| Q2 (15/01/2022) | 88.704 corridas; soma de `total_amount` = 1.608.275,65; média de `trip_distance` = 8,8324 |
| Q4 | 1.657.120 inválidas (4,18%); falhas: distância 574.059, valor 262.015, ordem 32.035, duração 593.414, origem 564.258, destino 431.714 |
| Q6 | Upper East Side North 1.695.273; Upper East Side South 1.613.062; Midtown Center 1.447.852; Murray Hill 1.167.949; Times Sq/Theatre District 1.167.077 (todas em Manhattan) |

Q3:

| `payment_type` | Corridas | Soma de `total_amount` (USD) | Ticket médio (USD) |
|---|---|---|---|
| 1 | 30.085.763 | 677.125.686,77 | 22,5065 |
| 2 | 7.763.339 | 141.426.026,94 | 18,2172 |
| 0 | 1.368.303 | 39.130.430,86 | 28,5978 |
| 4 | 244.364 | -234.453,57 | -0,9594 |
| 3 | 194.323 | 1.950.191,54 | 10,0358 |
| 5 | 6 | 62,65 | 10,4417 |
