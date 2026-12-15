# Changelog

Formato baseado em [Keep a Changelog](https://keepachangelog.com/pt-BR/1.1.0/), com versões em [SemVer](https://semver.org/lang/pt-BR/). Cada versão tem uma tag no Git e a mesma tag na imagem do Cloud Run Job em uso: `us-central1-docker.pkg.dev/lab-da-academy/diego-nyc-taxi/pipeline` até a 1.0.0 e `us-central1-docker.pkg.dev/nyc-taxi-517614/nyc-taxi/pipeline` (ambiente pessoal) a partir da 1.1.0.

## [Não lançado]

## [1.2.0] - 2026-12-15

O caminho do Dataform no ambiente pessoal ganha a mesma trava de bytes do caminho Python: cada ação é estimada por dry run antes de a invocação ser criada. Em 2019-01 a estimativa dá cerca de 0,96 GiB na silver e 0,67 GiB no gold, abaixo dos tetos. O job do ambiente pessoal usa a imagem `87da9a34b561`. Tabelas, colunas e números não mudam, e o lab-da-academy continua na 1.0.0.

### Adicionado
- Trava de bytes no Dataform. Antes de criar a invocação, cada ação das tags escolhidas passa por um dry run no BigQuery, que é gratuito. Se alguma ler mais que o teto da sua tag, a invocação não é criada e nada é cobrado. Os tetos padrão são os do caminho Python (silver 5 GiB, gold 10 GiB, consumo 1 GiB), configuráveis por `DATAFORM_TETO_GIB_SILVER`, `_GOLD` e `_CONSUMO` (no Terraform, `dataform_teto_gib`). Ação que lê tabela criada na mesma execução fica sem estimativa e não bloqueia. (#16)
- `python -m ingestion.dataform --estimar`: mostra os bytes estimados de cada ação, sem rodar. (#16)

### Alterado
- O Cloud Run Job criado pelo Terraform recebe as variáveis `DATAFORM_TETO_GIB_*` com os tetos de `dataform_teto_gib`. (#16)

## [1.1.0] - 2026-12-14

O pipeline passa a rodar também num projeto próprio do GCP (`nyc-taxi-517614`), com a infraestrutura criada pelo Terraform, e nesse ambiente a silver, o gold e as tabelas de consumo saem do Dataform. Validado pelo job em 14/12 com 2019-01 (imagem `20cdc2491739`): 7.696.617 linhas no arquivo, no bronze e na silver, Q4 = 280.103 e Q6 com Upper East Side North em 1º (334.472), os mesmos números do lab-da-academy. O lab-da-academy continua com o caminho Python e não muda.

### Adicionado
- `config/lab.env` e `config/pessoal.env.exemplo`: os nomes dos recursos do GCP de cada ambiente. `AMBIENTE=<nome> scripts/deploy.sh` usa `config/<nome>.env`; sem `AMBIENTE`, continua o lab-da-academy. (#9)
- `infra/`: Terraform que cria, num projeto do GCP em que se é owner, APIs, bucket, datasets sem expiração, Artifact Registry, conta de serviço com papéis mínimos, Cloud Run Job, Cloud Scheduler mensal e alerta por e-mail de execução com falha. O lab-da-academy não é gerenciado por ele. (#11)
- Dataform para a silver, o gold e as tabelas de consumo no ambiente pessoal (`workflow_settings.yaml`, `definitions/`, `includes/`). Com `MOTOR_TRANSFORMACAO=dataform`, o job carrega o bronze e dispara uma invocação pela API (`ingestion/dataform.py`): uma ação por mês da silver, gold incremental ou completo e as quatro tabelas de consumo. O SQL compilado é o mesmo do caminho Python. O padrão continua `python`, então o lab-da-academy não muda. Passo a passo em `docs/dataform.md`. (#12)
- Conferências (assertions) do Dataform: linhas da silver iguais às do bronze por mês, `flag_qualidade` válida, soma do gold igual à silver, grão único do gold e totais do consumo iguais aos do gold. (#12)
- `python -m ingestion.dataform`: roda o Dataform fora do job (silver dos meses, só gold, gold completo) ou imprime as variáveis de compilação. (#12)
- `infra/dataform.tf`: repositório do Dataform ligado ao GitHub, secret do token (o valor entra à mão), conta de serviço `nyc-taxi-dataform`, dataset `nyc_conferencias` e os papéis do modo strict act-as. (#12)
- Testes que compilam o projeto do Dataform e comparam com o Python (os 189 meses do catálogo) e que rodam o pipeline com o SQL compilado no DuckDB. Precisam da CLI do Dataform (`npm install -g @dataform/cli@3.2.1`); sem ela, são pulados. (#12)

### Alterado
- `scripts/deploy.sh` deixa de ter projeto, região, bucket, datasets, repositório e job fixos no código e os lê do arquivo de ambiente. O comportamento padrão não muda. (#9)

## [1.0.0] - 2026-12-05

Versão entregue na revisão de 03/12: o pipeline processa qualquer mês de 2011 em diante até o gold, e o dashboard do Looker Studio lê qualquer período carregado. O código é o que roda no Cloud Run Job (imagem `ad178fce207c`).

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

## [0.9.0] - 2026-12-02

Pipeline completo no Cloud Run Job, ainda sem o dashboard. O período do gold é fixo em 2022.

### Adicionado
- Catálogo dos schemas dos Parquet da TLC de 2011-01 a 2026-09 (`catalogo_schemas`), com as diferenças entre versões e as colunas por período em `docs/schema/diferencas.md`.
- Download dos arquivos mensais da TLC e envio ao Cloud Storage em `raw/`, só para meses de 2011 em diante. A ingestão distingue mês ainda não publicado de bloqueio da CDN da TLC.
- DDLs do bronze e da silver, e gerador do SQL bronze → silver tolerante às diferenças de schema.
- Carga no BigQuery, ligada ao `ingestion/main.py`: bronze (uma tabela por mês), zonas, catálogo, silver, `log_execucoes` (uma linha por mês) e gold.
- Gold `agg_corridas_dia`, com `mes_referencia` no grão e a contagem de corridas inválidas pela regra do enunciado (duração de 60 a 10.800 s).
- Gold incremental: atualiza só os meses carregados (DELETE + INSERT); `--gold-completo` reconstrói tudo. O label `parametros` registra o período e a regra.
- Consultas obrigatórias Q2, Q3, Q4 e Q6 sobre o gold, e as tabelas de consumo `agg_q2_um_dia`, `agg_q3_por_pagamento`, `agg_q4_corridas_invalidas` e `agg_q6_destinos`, refeitas depois do gold.
- `--gold-mes` em `ingestion.sql`: monta e testa o gold com um mês só, para poupar cota.
- Teste no BigQuery que compara as consultas do gold com a silver.
- `ingestion/Dockerfile`, `.dockerignore` e `scripts/deploy.sh` (build, push, update e execução do Cloud Run Job, com a imagem marcada pelo commit).
- Agendamento documentado em `scheduling/README.md`, com o comando do Cloud Scheduler para o owner do projeto.

[1.2.0]: https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/compare/v1.1.0...v1.2.0
[1.1.0]: https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/compare/v1.0.0...v1.1.0
[1.0.0]: https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/compare/v0.9.0...v1.0.0
[0.9.0]: https://github.com/DiegoAlessandro-IPNET/nyc-taxi-pipeline/releases/tag/v0.9.0
