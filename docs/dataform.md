# Dataform: silver, gold e consumo

No ambiente pessoal (projeto próprio do GCP), a silver, o gold e as tabelas de consumo saem do **Dataform**. O Cloud Run Job continua baixando os arquivos da TLC, gravando no Cloud Storage, atualizando o catálogo e carregando o bronze, e no fim dispara o Dataform. No lab-da-academy nada muda: lá o job segue com o SQL gerado em Python (`MOTOR_TRANSFORMACAO=python`, o padrão), que fica como plano B.

```
Cloud Run Job (Python)                         Dataform (repositório nyc-taxi)
  download → GCS → catálogo → bronze  ──API──►  silver_AAAA_MM (um por mês)  ─┐
                                                  silver_igual_bronze           │ tag silver
                                                  silver_flag_qualidade        ─┘
                                                  agg_corridas_dia             ─┐ tag gold
                                                  gold_igual_silver, gold_grao_unico ┘
                                                  agg_q2/q3/q4/q6              ─┐ tag consumo
                                                  consumo_igual_gold           ─┘
  ◄── espera o fim, conta a silver de cada mês, confere com o bronze e grava log_execucoes
```

## Onde está cada coisa

| Arquivo | Conteúdo |
|---|---|
| `workflow_settings.yaml` | Projeto, região, datasets padrão e variáveis de compilação |
| `includes/variaveis.js` | Lê e valida as variáveis (`catalogo`, `meses`, `gold_completo`, datasets) |
| `includes/silver.js` | Gera o SQL da silver de um mês a partir da linha do catálogo (mesma lógica de `ingestion/silver_sql.py`) |
| `includes/gold.js` | Regra de corrida válida, label `parametros` e trechos da carga completa e da incremental |
| `definitions/fontes/bronze.js` | Declara as tabelas do bronze que o Dataform lê |
| `definitions/silver/yellow_trips.sqlx` | DDL da silver (`CREATE TABLE IF NOT EXISTS`) |
| `definitions/silver/meses.js` | Uma ação por mês do catálogo recebido (`silver_2019_01`, ...) |
| `definitions/gold/agg_corridas_dia.sqlx` | Gold: incremental (DELETE + INSERT dos meses numa transação) ou completo |
| `definitions/gold/consumo/*.sqlx` | As quatro tabelas de consumo (`type: "table"`) |
| `definitions/conferencias/*.js` | Assertions: falham se a consulta devolver alguma linha |
| `ingestion/dataform.py` | Chamada à API: compila a branch, roda a invocação e espera |
| `infra/dataform.tf` | Repositório do Dataform, secret do token, conta de serviço e permissões |

O Dataform exige `definitions/` na raiz do repositório do Git. Por isso o projeto não fica numa subpasta.

## Decisões

- **Silver gerada na compilação.** O Dataform monta o SQL antes de rodar e não consulta o BigQuery nessa hora. Por isso quem dispara manda, na variável `catalogo`, as linhas de `catalogo_schemas` dos meses a carregar: nomes e tipos das colunas de cada mês. Com isso, o JS gera o mesmo SQL que o Python: sinônimos, `SAFE_CAST`, colunas ausentes ou vazias como `NULL`, tipos incompatíveis como `NULL`, colunas desconhecidas só no bronze e `flag_qualidade`. Os avisos de drift continuam no log pelo Python.
- **Silver e gold como `operations`.** Os dois fazem o mesmo DELETE + INSERT numa transação que o caminho Python. Avaliei o tipo `incremental` do Dataform:
  - no gold, não é atômico (apaga numa instrução e insere em outra);
  - na silver, a estratégia `insert_overwrite` usa um `MERGE ... ON FALSE` que pode ler a silver inteira. O `DELETE` da partição inteira, por outro lado, só mexe em metadados.
- **Consumo como `table`.** É o uso nativo: o Dataform faz o `CREATE OR REPLACE TABLE ... AS SELECT` e grava as descrições das colunas.
- **Conferência do gold.** A carga incremental começa com dois `ASSERT` nos metadados (`INFORMATION_SCHEMA`), como `conferir_gold` no Python. Ela se recusa a trocar meses num gold com outro schema ou com outra regra (label `parametros`).
- **Mesmo SQL que o Python.** `tests/test_dataform.py` compila o projeto e confere:
  - a silver dos 189 meses do catálogo e de casos de drift sintéticos;
  - o DDL da silver, o gold completo e o incremental;
  - as quatro tabelas de consumo;
  - a regra e o hash do label.

  `tests/test_pipeline_dataform.py` roda o pipeline com o SQL compilado no DuckDB e confere que as tabelas e o log saem iguais aos do caminho Python, com as assertions passando.
- **Trava de bytes por dry run.** O caminho Python usa `maximum_bytes_billed` em cada consulta. O Dataform 3.2.1 não aceita esse limite em lugar nenhum: nem na ação, nem no `workflow_settings.yaml`, nem na invocação. O BigQuery também não tem variável de sistema que limite bytes num script. Por isso o `ingestion/dataform.py` faz uma trava antes de rodar (veja "Trava de bytes" abaixo).

## Variáveis de compilação

| Variável | Padrão | Uso |
|---|---|---|
| `bronze`, `silver`, `gold` | `nyc_bronze`, `nyc_silver`, `nyc_gold` | Datasets do ambiente |
| `catalogo` | vazio | JSON com os meses da silver: `[{"mes": "2019-01-01", "versao": "v6", "colunas": [["VendorID", "int64"], ...]}]` |
| `meses` | os do catálogo | Meses do gold, separados por vírgula (`2019-01-01,2019-02-01`) |
| `gold_completo` | `false` | `true` reconstrói o gold inteiro a partir da silver |

Sem meses e sem `gold_completo`, a ação do gold fica desligada.

## Primeira vez no ambiente pessoal

1. **Token do GitHub.** Crie um token *fine-grained* só para o repositório `nyc-taxi-pipeline`, com permissão **Contents: Read and write** (o que a documentação do Dataform pede para ligar um repositório). Guarde-o num gerenciador de senhas.
2. **Terraform.** Rode `cd infra && terraform plan`, confira e depois `terraform apply`. O apply cria:
   - as APIs do Dataform e do Secret Manager;
   - o secret vazio, a conta `nyc-taxi-dataform` e o dataset `nyc_conferencias`;
   - o repositório `nyc-taxi` e os papéis;
   - no job, as variáveis `MOTOR_TRANSFORMACAO=dataform`, `DATAFORM_REPOSITORIO` e `DATAFORM_SA`.
3. **Valor do secret** (o token não passa pelo Terraform):
   ```bash
   printf '%s' "<token>" | gcloud secrets versions add "$(terraform -chdir=infra output -raw dataform_secret_token)" --data-file=-
   ```
   O Dataform usa a versão `dataform_token_versao` do secret (padrão `1`). Quando o token vencer, adicione outra versão, aumente a variável no `terraform.tfvars` e rode `terraform apply`.
4. **Compilar no console.** Abra BigQuery > Dataform > `nyc-taxi`, crie um workspace e confira que compila sem erros. Os nomes do console mudam com frequência; se não achar, procure "Dataform" na busca do console.
5. **Primeira execução pela máquina local, a partir da branch** (antes do merge):
   ```bash
   set -a; source config/pessoal.env; set +a
   export DATAFORM_REPOSITORIO=$(terraform -chdir=infra output -raw dataform_repositorio)
   export DATAFORM_SA=$(terraform -chdir=infra output -raw dataform_sa)
   export DATAFORM_GIT_REF=<branch do PR>
   python -m ingestion.dataform --mes 2019-01 --imprimir   # confere as variáveis
   python -m ingestion.dataform --mes 2019-01              # silver + gold + consumo de 2019-01
   ```
   O catálogo vem de `docs/schema/catalogo_schemas.csv`. O bronze de 2019-01 tem que estar carregado.
6. **Conferir os números de referência** no BigQuery:
   ```sql
   SELECT mes_referencia, COUNT(*) AS linhas FROM `nyc-taxi-517614.nyc_silver.yellow_trips`
   WHERE mes_referencia = '2019-01-01' GROUP BY 1;                       -- 7.696.617
   SELECT SUM(corridas_invalidas) FROM `nyc-taxi-517614.nyc_gold.agg_q4_corridas_invalidas`
   WHERE data_referencia BETWEEN '2019-01-01' AND '2019-01-31';          -- 280.103
   SELECT SUM(corridas_invalidas) FROM `nyc-taxi-517614.nyc_gold.agg_q4_corridas_invalidas`
   WHERE data_referencia BETWEEN '2022-01-01' AND '2022-12-31';          -- 1.657.120
   ```
7. **Pelo job.** Faça o merge, depois `AMBIENTE=pessoal scripts/deploy.sh deploy` e `AMBIENTE=pessoal scripts/deploy.sh execute 2019-01 2019-01`. O log da execução fica no console do Dataform (Execuções) e em `nyc_bronze.log_execucoes`.

## Trava de bytes

Depois de compilar e antes de criar a invocação, o `ingestion/dataform.py` lê o SQL compilado de cada ação ligada das tags da execução (`query_compilation_result_actions`) e faz um *dry run* no BigQuery. O dry run é gratuito e devolve os bytes que a consulta leria. Se alguma ação passar do teto da sua tag, a invocação não é criada e nada é cobrado. A mensagem diz qual ação passou, quanto leria e qual variável aumentar. O gold incremental começa com dois `ASSERT` (só metadados) antes da transação, e o dry run do script inteiro dá 0 bytes; por isso, quando há comandos antes do bloco `BEGIN ... END`, os dois trechos são estimados separados e somados (2019-01: cerca de 0,67 GiB).

| Tag | Teto padrão | Variável de ambiente |
|---|---|---|
| `silver` | 5 GiB | `DATAFORM_TETO_GIB_SILVER` |
| `gold` | 10 GiB | `DATAFORM_TETO_GIB_GOLD` |
| `consumo` | 1 GiB | `DATAFORM_TETO_GIB_CONSUMO` |

No job, os tetos vêm da variável `dataform_teto_gib` do Terraform. As conferências (assertions) entram no teto da tag delas.

```bash
python -m ingestion.dataform --mes 2019-01 --estimar                              # bytes de cada ação, sem rodar
DATAFORM_TETO_GIB_SILVER=0.01 python -m ingestion.dataform --mes 2019-01          # recusa: teste da trava
```

**Limites da trava:**
- Uma ação que lê uma tabela criada na mesma execução não tem como ser estimada. É o caso da primeira montagem da silver, ou de um `--gold-completo` antes de o gold existir. Ela aparece como "sem estimativa" e não bloqueia.
- Nos scripts com DML, o BigQuery estima pelo tamanho atual das tabelas. A estimativa é de cima, mas não é exata.
- Uma execução disparada direto pela interface do Dataform não passa pelo Python, então não passa pela trava.

**Complemento: cota diária do BigQuery.** Para cobrir também as execuções pela interface, crie uma cota personalizada no projeto pessoal:
1. No console, vá em IAM e administrador > Cotas e limites do sistema.
2. Filtre pela BigQuery API e escolha "Query usage per day per user".
3. Em Editar, informe o valor em TiB (por exemplo, 0,05 = ~51 GiB) e envie.

É a mesma trava que estourou no lab em 01/12 ("Custom quota exceeded"). Ela vale para cada usuário e conta de serviço do projeto, zera à meia-noite do horário do Pacífico e é proativa: recusa a consulta que passaria do limite.

## Outros usos

```bash
python -m ingestion.dataform --so-gold --mes 2022-01 --mes 2022-02   # gold desses meses + consumo (sem silver)
python -m ingestion.dataform --gold-completo                         # reconstrói o gold + consumo
```

No console do Dataform dá para rodar também com as variáveis à mão. Copie a saída de `--imprimir` para as variáveis de compilação de uma configuração de release.

## Workflows (próximo passo)

O Cloud Workflows pode orquestrar o mesmo fluxo sem o job esperar o Dataform. O fluxo seria:

1. executar o Cloud Run Job com `--skip-transform` (conector do Cloud Run);
2. ler o catálogo dos meses (conector do BigQuery);
3. criar a compilação e a invocação do Dataform (conector do Dataform) e esperar.

O desenho das ações e das tags não muda.
