# Lab de Engenharia de Dados

Pipeline de ponta a ponta com os dados Yellow Taxi da TLC (NYC).

1. Baixar os dados com Python
2. Armazenar os arquivos brutos no Cloud Storage
3. Carregar e tratar no BigQuery
4. Agendar a execução
5. Dashboard no Looker Studio
6. Documentar e apresentar

O pipeline aceita qualquer mês de **2011-01 em diante**, do download até o gold. 2009 e 2010 ficam fora, porque têm outro layout ([`docs/schema/escopo.md`](docs/schema/escopo.md)). O dashboard mostra qualquer período carregado; o padrão da apresentação é **2022**.

## Dashboard no Looker Studio

O Looker lê só as quatro tabelas de consumo de `diego_gold`. Elas têm uma linha por dia e só somas e contagens ([detalhes](docs/schema/gold_agg_corridas_dia.md#tabelas-de-consumo)). O período é escolhido no Looker, e as médias, os percentuais e os rankings são calculados lá. Os nomes de menu podem variar um pouco com o idioma da conta.

### 1. Fontes de dados

Criar uma fonte BigQuery para cada tabela, em `lab-da-academy` → `diego_gold`:

| Tabela | Pergunta |
|---|---|
| `agg_q2_um_dia` | Q2: um dia |
| `agg_q3_por_pagamento` | Q3: por forma de pagamento |
| `agg_q4_corridas_invalidas` | Q4: corridas que quebram a regra |
| `agg_q6_destinos` | Q6: destinos |

Em cada fonte:
- `data_referencia` tem de estar com o tipo **Data**.
- `payment_type` e `do_location_id` com agregação padrão **Nenhuma**: são códigos, não valores a somar.
- As demais medidas com agregação padrão **Soma**.
- Depois de uma carga nova, usar **Atualizar dados** no relatório (o Looker guarda os dados em cache). Se as colunas da tabela mudarem, usar **Atualizar campos** na fonte.

### 2. Controle de período com padrão 2022

1. **Adicionar um controle → Controle de período**, no topo da página.
2. Em **Período padrão**, escolher **Personalizado → Fixo**: **01/01/2022 a 31/12/2022**.
3. Em cada gráfico da página, conferir que a **Dimensão do período** é `data_referencia` e que o período padrão do gráfico é **Automático**. Um período próprio no gráfico ignora o controle.

Quem abre o relatório vê 2022 e pode escolher qualquer outro período carregado. Um período sem dados carregados aparece vazio.

**Usar sempre `data_referencia`.** Ela é o dia do embarque, ou o 1º dia do mês do arquivo se o embarque tem data fora desse mês (há corridas com data errada na origem). Com ela, 2022 inteiro dá exatamente as respostas da entrega.

**Q2 (um dia):** pôr em uma página separada, com um controle de período próprio e o padrão **Fixo de 15/01/2022 a 15/01/2022**. Na mesma página, o controle de 2022 mudaria o resultado.

### 3. Campos calculados

Criar na fonte de dados (**Adicionar um campo**), para valer em todos os gráficos. A média é sempre soma dividida por contagem **depois** de filtrar: somar ou tirar a média de médias diárias daria outro número.

| Fonte | Campo | Fórmula | Tipo |
|---|---|---|---|
| Q2 | Distância média (milhas) | `SUM(soma_trip_distance) / SUM(qtd_trip_distance)` | Número |
| Q3 | Ticket médio (USD) | `SUM(soma_total_amount) / SUM(qtd_total_amount)` | Moeda (USD) |
| Q3 | Forma de pagamento | `CASE payment_type WHEN 0 THEN "Flex Fare" WHEN 1 THEN "Cartão de crédito" WHEN 2 THEN "Dinheiro" WHEN 3 THEN "Sem cobrança" WHEN 4 THEN "Disputa" WHEN 5 THEN "Desconhecido" WHEN 6 THEN "Viagem anulada" ELSE "Outro" END` | Texto |
| Q4 | % inválidas | `SUM(corridas_invalidas) / SUM(corridas)` | Porcentagem |
| Q4 | % falha de distância | `SUM(falha_distancia) / SUM(corridas)` | Porcentagem |
| Q4 | % falha de valor, ordem, duração, origem, destino | o mesmo, com `falha_valor`, `falha_ordem`, `falha_duracao`, `falha_origem` e `falha_destino` | Porcentagem |
| Q6 | Zona de destino | `CONCAT(zona, " (", CAST(do_location_id AS TEXT), ")")` | Texto |

- **Q3, percentual das corridas:** na métrica `corridas`, usar o cálculo de comparação **Porcentagem do total**.
- **Q4:** uma corrida pode falhar mais de uma condição, então as falhas não somam o total de inválidas.
- **Q6:** o código entra no nome porque o lookup da TLC repete nomes (Corona é 56 e 57).

### 4. Gráficos e ordem

| Pergunta | Gráfico | Dimensão | Métricas | Ordem |
|---|---|---|---|---|
| Q2 | visões gerais | – | `corridas`, `soma_total_amount`, Distância média | – |
| Q3 | tabela ou barras | Forma de pagamento | `corridas`, `soma_total_amount`, Ticket médio | `corridas`, decrescente |
| Q4 | visões gerais e barras | – | `corridas_invalidas`, % inválidas, as seis `falha_*` | – |
| Q6 | barras, **5 barras** | Zona de destino (e `borough`) | `corridas` | `corridas`, decrescente; sem agrupar as demais em "Outros" |

### 5. Conferência com o período em 2022

| Pergunta | Esperado |
|---|---|
| Q2, 15/01/2022 | 88.704 corridas; US$ 1.608.275,65; 8,83 milhas |
| Q3, pagamento 1 | 30.085.763 corridas; US$ 677.125.686,77; ticket médio de US$ 22,51 |
| Q4 | 1.657.120 inválidas (4,18%); falhas: distância 574.059, valor 262.015, ordem 32.035, duração 593.414, origem 564.258, destino 431.714 |
| Q6 | Upper East Side North 1.695.273; Upper East Side South 1.613.062; Midtown Center 1.447.852; Murray Hill 1.167.949; Times Sq/Theatre District 1.167.077 |

Os números não podem mudar quando outros meses forem carregados. A lista completa está em [`docs/schema/gold_agg_corridas_dia.md`](docs/schema/gold_agg_corridas_dia.md#tamanho-e-resultados-montado-em-02122026).

## Uso de IA

O desenvolvimento contou com o apoio do Claude Code (Anthropic) para pesquisa, revisão e escrita de código e documentação. As decisões de arquitetura, a validação dos resultados e os commits são do autor.
