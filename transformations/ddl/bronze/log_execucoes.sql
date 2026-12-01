-- Bronze: log de execução da ingestão (1 linha por execução e mês processado).
--
-- Gravado pela ingestão também em caso de falha (try/finally). linhas_descartadas =
-- linhas da silver com flag_qualidade diferente de 'OK' (a silver não apaga linhas).
-- avisos: drift de schema que não impede a carga (coluna desconhecida, tipo incompatível).
--
-- Placeholders ${project} e ${bronze} trocados por ingestion/sql.py.

CREATE TABLE IF NOT EXISTS `${project}.${bronze}.log_execucoes` (
  execucao_id        STRING    NOT NULL OPTIONS (description = 'Identificador da execução (o mesmo para todos os meses de uma execução).'),
  mes_referencia     DATE      NOT NULL OPTIONS (description = 'Mês processado (1º dia do mês).'),
  inicio             TIMESTAMP NOT NULL OPTIONS (description = 'Início do processamento do mês (UTC).'),
  fim                TIMESTAMP NOT NULL OPTIONS (description = 'Fim do processamento do mês (UTC).'),
  status             STRING    NOT NULL OPTIONS (description = 'SUCESSO, FALHA ou INDISPONIVEL (mês ainda não publicado pela TLC).'),
  linhas_arquivo     INT64     OPTIONS (description = 'Linhas do Parquet (rodapé).'),
  linhas_bronze      INT64     OPTIONS (description = 'Linhas carregadas na tabela mensal do bronze.'),
  linhas_silver      INT64     OPTIONS (description = 'Linhas do mês na silver.'),
  linhas_descartadas INT64     OPTIONS (description = 'Linhas do mês na silver com flag_qualidade diferente de OK (problema técnico; nenhuma linha é apagada).'),
  mensagem_erro      STRING    OPTIONS (description = 'Erro, quando status = FALHA.'),
  avisos             STRING    OPTIONS (description = 'Avisos do mês, separados por "; ": COLUNA_DESCONHECIDA (fica só no bronze) e TIPO_INCOMPATIVEL (vira NULL na silver). NULL se não houver.')
)
OPTIONS (
  description = 'Log de execução da ingestão Yellow Taxi: uma linha por execução e mês.',
  expiration_timestamp = NULL
);

-- Colunas acrescentadas depois da criação da tabela (no-op se o CREATE acima as criou).
ALTER TABLE `${project}.${bronze}.log_execucoes`
ADD COLUMN IF NOT EXISTS avisos STRING
  OPTIONS (description = 'Avisos do mês, separados por "; ": COLUNA_DESCONHECIDA (fica só no bronze) e TIPO_INCOMPATIVEL (vira NULL na silver). NULL se não houver.');

ALTER TABLE `${project}.${bronze}.log_execucoes`
SET OPTIONS (expiration_timestamp = NULL);
