# Gold: `diego_gold.agg_corridas_dia`

Tabela agregada que serve de base para as consultas obrigatórias do dashboard (Q2, Q3, Q4 e Q6). O Looker Studio lê só o gold.

O SQL fica em [`transformations/gold/agg_corridas_dia.sql`](../../transformations/gold/agg_corridas_dia.sql), e as consultas em [`transformations/queries/`](../../transformations/queries/).

## Período

O gold lê da silver só os meses do período da entrega: **2022-01 a 2022-12**, pelo `mes_referencia` (mês do arquivo).
- **Respostas estáveis:** "tabela inteira" nas consultas quer dizer esse período. Assim as respostas não mudam se os meses de demonstração (2011-01, 2026-06) entrarem na silver, nem quando o agendamento carregar meses novos.
- **Para ampliar:** mudar `gold_mes_inicio`/`gold_mes_fim` em [`ingestion/parametros_gold.py`](../../ingestion/parametros_gold.py) e reconstruir a tabela.
- **Corridas com data errada:** um arquivo de 2022 traz algumas corridas com embarque fora de 2022. Elas entram no gold, porque estão na tabela. Ficam com um `dia` fora do período e caem na Q3, Q4 e Q6, mas não na Q2, que filtra um dia específico.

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

## Como mudar um limite ou o período

1. Editar `PARAMETROS_GOLD` em `ingestion/parametros_gold.py`. O comentário de cada chave diz o que ela controla. A duração é em segundos inteiros.
2. Rodar `pytest`. O teste `test_valores_padrao_da_entrega` falha de propósito, como lembrete de atualizar esta página.
3. Reconstruir o gold (abaixo) e atualizar esta página.

## Como montar

É preciso ter `roles/bigquery.jobUser` e a silver carregada. Há duas formas, e rodar qualquer uma de novo **não duplica**:

| Forma | Quando | O que faz | Leitura da silver |
|---|---|---|---|
| **Incremental** (padrão do `main`) | carga normal | `DELETE` + `INSERT` só dos meses carregados, numa transação | uns 0,2 GiB por mês de 2022 |
| **Completa** (`--gold-completo`) | 1ª montagem, mudança de regra, período ou schema | `CREATE OR REPLACE TABLE`, atômico | 3,44 GiB |

- **Uma fonte só:** o SQL incremental é gerado por [`ingestion/gold_sql.py`](../../ingestion/gold_sql.py) a partir do `SELECT` de `agg_corridas_dia.sql`. Só o filtro de meses muda (os testes conferem).
- **Meses que entram:** os que terminaram com `SUCESSO` na execução e estão no período do gold. Um mês fora do período (demonstração) não entra. Um mês com `FALHA` mantém no gold a versão anterior.
- **Conferência antes do incremental:** a carga lê os metadados da tabela (sem custo) e recusa se ela não existe, se tem outro schema ou se o label `parametros` é diferente. O label é um resumo do período e da regra. Assim não ficam na mesma tabela meses contados com regras diferentes. A mensagem pede `--gold-completo`; a carga nunca cai sozinha na reconstrução completa, que é cara.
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

**Conferência com um mês só, antes do período inteiro.** Serve para gastar pouco da cota diária de consulta: `--gold-mes` reduz o período a um mês, e `GOLD_MES` faz o mesmo no teste de comparação. A tabela fica parcial até a montagem completa substituí-la, e o incremental se recusa a usá-la.

```bash
python -m ingestion.sql transformations/gold/agg_corridas_dia.sql --gold-mes 2022-01 \
  | bq query --use_legacy_sql=false --location=us-central1
GOLD_MES=2022-01 RODAR_TESTES_BIGQUERY=1 pytest -m bigquery -v   # exige as variáveis de ambiente de "Testes"
```

No pipeline, o `ingestion/main.py` atualiza o gold uma vez no fim da execução, se algum mês deu certo. Para pular, use `--skip-gold`; o backfill usa essa opção para rodar o `--dry_run` acima com a silver completa antes de montar o gold.

**Conferir uma carga incremental:** [`transformations/validacao/gold_por_mes.sql`](../../transformations/validacao/gold_por_mes.sql) dá linhas, somas e uma impressão digital de cada mês. Rodar antes e depois: o mês refeito tem de ter os mesmos números, e os outros, a mesma `impressao_exata`.

## Consultas

Cada consulta tem um par em `transformations/queries/silver/`, com a mesma pergunta respondida direto na silver. O par serve ao teste e mostra quanto o gold economiza:
- cada consulta no gold lê poucos MB (o BigQuery cobra no mínimo 10 MB por consulta);
- cada referência na silver lê de 1 a 2,2 GB.

| Arquivo | Pergunta | No gold |
|---|---|---|
| `q2_um_dia.sql` | 15/01/2022: corridas, soma de `total_amount`, média de `trip_distance` (todas as corridas) | `WHERE dia = '2022-01-15'`; média = `SUM(soma_trip_distance) / SUM(qtd_trip_distance)` |
| `q3_por_pagamento.sql` | Por `payment_type` não nulo: corridas, soma e ticket médio (`AVG(total_amount)`), da maior para a menor quantidade | ticket = `SUM(soma_total_amount) / SUM(qtd_total_amount)`; empate desfeito por `payment_type` |
| `q4_corridas_invalidas.sql` | Inválidas (corridas distintas) e falhas de cada condição, numa linha | soma de `corridas_invalidas` e das seis `falha_*` |
| `q6_destinos.sql` | 5 zonas de destino com mais corridas, sem 264 e 265: zona, borough e quantidade | agrupa por `do_location_id`; empate desfeito pelo ID |

```bash
export GCP_PROJECT_ID=lab-da-academy BQ_DATASET_GOLD=diego_gold
python -m ingestion.sql transformations/queries/q3_por_pagamento.sql | bq query --use_legacy_sql=false --location=us-central1
```

## Tabelas de consumo

Uma tabela por consulta obrigatória, para o Looker Studio ler a resposta pronta. Os SQL ficam em [`transformations/gold/consumo/`](../../transformations/gold/consumo/):

| Tabela em `diego_gold` | Linhas | Colunas além das da consulta |
|---|---|---|
| `agg_q2_um_dia` | 1 | `dia` |
| `agg_q3_por_pagamento` | uma por `payment_type` | `posicao` |
| `agg_q4_corridas_invalidas` | 1 | – |
| `agg_q6_destinos` | 5 | `posicao` |

- **Só leem o gold** (`agg_corridas_dia`), uns 60 MB no total. A silver não é lida.
- **Mesma consulta:** o texto de `transformations/queries/qN_*.sql` está dentro de cada tabela, e os testes conferem que é igual.
- **`posicao`:** uma tabela não guarda a ordem das linhas. No Looker, ordenar por `posicao`.
- **Quando são refeitas:** no fim do `main`, logo depois do gold e só se ele mudou. Com `--skip-gold`, nem o gold nem o consumo mudam. Se o gold falhar, o consumo fica como estava.
- **`CREATE OR REPLACE`:** rodar de novo não duplica, e as tabelas nascem sem expiração.
- **Gold parcial** (`--gold-mes`): a montagem do consumo se recusa a rodar.

Montadas pela primeira vez em 02/12/2026, pela execução `diego-nyc-taxi-pipeline-6jg48` do Cloud Run Job (2022-01). As respostas são iguais às da seção [Tamanho e resultados](#tamanho-e-resultados-montado-em-02122026).

Refazer só o consumo:

```bash
python -m ingestion.sql transformations/gold/consumo/agg_q3_por_pagamento.sql \
  | bq query --use_legacy_sql=false --location=us-central1 --dry_run
python -m ingestion.bigquery_load --atualizar-consumo
```

## Testes

**Locais** (`tests/test_gold.py` e `tests/test_parametros_gold.py`, sem GCP). Conferem que:
- a lista de colunas do `CREATE` segue a ordem do `SELECT` (com `CREATE ... AS SELECT` e lista de colunas, o BigQuery casa as colunas pela posição);
- o gold lê só a silver, e só no período da entrega;
- cada consulta lê só o gold, e cada referência lê só a silver, com o mesmo filtro de período;
- cada consulta e sua referência devolvem as mesmas colunas;
- as seis condições da Q4 na silver têm exatamente o mesmo texto das do gold;
- os parâmetros recusam tipo errado, faixa invertida e chave faltando;
- o SQL incremental apaga e insere os mesmos meses, numa transação, só no gold, e o `SELECT` é o da reconstrução completa (`tests/test_gold_sql.py`);
- a carga incremental recusa tabela ausente, com outro schema ou com outros parâmetros (`tests/test_bigquery_load.py`), e o `main` só troca os meses que deram certo (`tests/test_main.py`);
- cada tabela de consumo escreve só nela mesma, lê só o gold e responde com a consulta obrigatória sem mudança (`tests/test_consumo.py`).

**Comparação no BigQuery** (`tests/test_gold_bigquery.py`). Roda cada consulta no gold e a sua referência na silver, e compara linha a linha:
- inteiros e textos têm de ser iguais;
- decimais podem diferir em até 1e-9 relativo, porque somas FLOAT64 em ordens diferentes mudam os últimos dígitos.

Também confere que:
- `SUM(corridas)` no gold é igual a `COUNT(*)` na silver no período, ou seja, nenhuma corrida se perdeu no `GROUP BY` (grupos com `dia` ou `payment_type` nulos);
- `corridas_invalidas` fica entre a maior `falha_*` e a soma delas.

Como rodar:
- **Fora da suíte padrão:** só roda com `RODAR_TESTES_BIGQUERY=1`.
- **Pré-requisitos:** ADC, `roles/bigquery.jobUser`, as variáveis de ambiente da ingestão, a silver carregada e o gold montado.
- **Custo:** o teste só lê dados, 5,4 GiB da silver (cerca de US$ 0,03) no período inteiro, ou uns 0,4 GiB com `GOLD_MES`. Cada consulta tem limite de 5 GB cobrados (`maximum_bytes_billed`); acima disso, o BigQuery recusa a consulta sem cobrar.

```bash
export GCP_PROJECT_ID=lab-da-academy GCS_BUCKET=diego-nyc-taxi BQ_LOCATION=us-central1 \
  BQ_DATASET_BRONZE=diego_bronze BQ_DATASET_SILVER=diego_silver BQ_DATASET_GOLD=diego_gold
RODAR_TESTES_BIGQUERY=1 pytest -m bigquery -v
```

## Tamanho e resultados (montado em 02/12/2026)

- **Silver lida pelo gold:** 2022-01..2022-12, 39.656.098 corridas.
- **Gold:** 316.087 linhas, 47 MiB, sem expiração, cluster em `dia` (reconstruído em 02/12 com `mes_referencia` e a duração do enunciado). `SUM(corridas)` = 39.656.098, igual à silver. 561 corridas têm `dia` fora de 2022.
- **Montagem:** lê 3,44 GiB da silver (10 das 30 colunas), cerca de US$ 0,02.
- **Teste gold × silver:** passou com o gold só de 2022-01 (6 de 6), antes da inclusão de `mes_referencia` e da troca da duração. O teste do ano inteiro lê 5,4 GiB da silver e ainda não foi rodado.
- **Q4 conferida fora do BigQuery:** os sete números são iguais aos contados direto nos 12 Parquet da TLC.
- **Carga incremental validada** (2022-01 refeito duas vezes com `bigquery_load --atualizar-gold`, 0,25 GiB por execução): depois de cada uma, 2022-01 com as mesmas 25.397 linhas, contagens e textos, e somas iguais (tolerância de 1e-9); os outros 11 meses com a mesma `impressao_exata`; total de 316.087 linhas e 39.656.098 corridas, sem chave repetida.

Respostas no gold do ano inteiro (Q2, Q3 e Q6 rodadas antes da reconstrução; não usam a regra):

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
