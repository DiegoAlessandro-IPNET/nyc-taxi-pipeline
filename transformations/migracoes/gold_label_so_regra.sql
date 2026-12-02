-- Uma vez, no gold montado até 02/12/2026: o label `parametros` deixa de incluir o período.
--
-- O label antigo (225c0b6e16f7) era o resumo de período + regra; o novo (${gold_parametros}) é só da
-- regra. A regra e o schema não mudaram, então os dados já estão certos e não é preciso
-- reconstruir: muda só o metadado. O ASSERT recusa se o gold não for o montado com essa regra.
-- Sem efeito nos dados. O ASSERT lê INFORMATION_SCHEMA (10 MB, o mínimo); o ALTER lê 0 bytes.
-- Depois, atualizar as tabelas de consumo: python -m ingestion.bigquery_load --atualizar-consumo
ASSERT (
  SELECT COUNT(*)
  FROM `${project}.${gold}.INFORMATION_SCHEMA.TABLE_OPTIONS`
  WHERE table_name = 'agg_corridas_dia'
    AND option_name = 'labels'
    AND option_value LIKE '%225c0b6e16f7%'
) = 1 AS 'o gold não tem o label antigo: já migrado, ou montado com outra regra (use --gold-completo)';

ALTER TABLE `${project}.${gold}.agg_corridas_dia`
SET OPTIONS (
  description = 'Corridas Yellow Taxi de todos os meses carregados na silver, por mês do arquivo, dia do embarque, payment_type e zona de destino. Todas as corridas, com contagem das inválidas pela regra de corrida válida.',
  labels = [('parametros', '${gold_parametros}')]
);
