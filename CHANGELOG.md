# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/).

## [Não lançado]

### Adicionado
- O gold aceita qualquer mês de 2011-01 em diante, e o dashboard, qualquer período carregado. 2009 e 2010 continuam recusados. (#1)
- Coluna `data_referencia` nas tabelas de consumo, para o filtro de período do Looker. (#1)
- `python -m ingestion.sql --periodo INICIO FIM`: período das consultas obrigatórias (padrão: 2022). (#1)
- Testes que executam o SQL do repositório no DuckDB: dados sintéticos na suíte padrão e os Parquet da TLC com `pytest -m tlc`. Provam que o filtro em 2022 reproduz as respostas da entrega. (#1)
- Instruções do dashboard no README: controle de período com padrão 2022 e campos calculados. (#1)
- `transformations/migracoes/gold_label_so_regra.sql`: troca o label do gold já montado, sem reconstruir. (#1)
- Testes do pipeline inteiro sem GCP, com os 10 schemas do catálogo (suíte padrão) e com um Parquet real da TLC de cada época (`TLC_EPOCAS=<pasta> pytest -m tlc`). O load local recusa o que a documentação do BigQuery não lista. (#3)

### Corrigido
- Meses com colunas vazias de tipo `null` (114 entre 2011-02 e 2020-10, como 2015-01 e 2019-01): o bronze passa a ser carregado por uma cópia com a coluna em `INT32`, porque o BigQuery não documenta suporte a esse tipo. O original continua em `raw/`. Não muda nenhuma tabela existente nem o schema da silver. (#3)

### Alterado
- `agg_q2_um_dia`, `agg_q3_por_pagamento`, `agg_q4_corridas_invalidas` e `agg_q6_destinos` passam a ter uma linha por dia e só somas e contagens. Médias, percentuais e rankings ficam para o Looker. **As colunas mudam:** recriar as tabelas e as fontes de dados. (#1)
- O label `parametros` do gold resume só a regra de corrida válida, sem o período. A carga incremental continua recusando outro schema ou outra regra. (#1)
- As consultas obrigatórias leem as tabelas de consumo com o período por parâmetro. (#1)
- A carga mensal agendada passa a entrar no gold e no consumo. (#1)

### Removido
- Período fixo de 2022 no gold (`gold_mes_inicio`, `gold_mes_fim`) e a opção `--gold-mes` de `ingestion.sql`. (#1)
- Colunas `dia`, `posicao`, `media_trip_distance` e `ticket_medio` das tabelas de consumo. (#1)
