"""Cópia de carga: o Parquet do mês sem colunas de tipo Arrow `null`.

Em 114 dos 189 meses catalogados (2011-02 a 2020-10), a TLC publica airport_fee,
congestion_surcharge ou improvement_surcharge inteiras vazias, com tipo `null`. No Parquet
isso é INT32 com tipo lógico Null, combinação que a tabela de conversões do BigQuery não
lista ("Other combinations of Parquet types and converted types are not supported").

Para esses meses, o load do bronze lê uma cópia em que a coluna vazia vira INT32 comum (o
tipo físico que ela já tem no arquivo), com todos os valores NULL. Nome, ordem, linhas e as
outras colunas não mudam. O original continua em raw/ e é ele que o catálogo descreve.
Meses sem coluna `null` são carregados direto do original.
"""

from __future__ import annotations

from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq

# Um lote = um row group. No maior mês (2012-03, 16,1 milhões de linhas), com 1 CPU e /tmp em
# memória: ~700 MiB de pico, contando o original e a cópia, e ~1 min. O job tem 1 GiB.
LINHAS_POR_LOTE = 100_000
BLOCO_LEITURA_BYTES = 1024 * 1024  # sem isso, o pyarrow lê o row group inteiro (o arquivo todo) de uma vez


def colunas_vazias(schema: pa.Schema) -> tuple[str, ...]:
    """Colunas de tipo Arrow `null`, que não têm tipo definido no Parquet."""
    return tuple(campo.name for campo in schema if pa.types.is_null(campo.type))


def schema_de_carga(schema: pa.Schema) -> pa.Schema:
    """O mesmo schema, com INT32 no lugar de `null`."""
    return pa.schema([c.with_type(pa.int32()) if pa.types.is_null(c.type) else c for c in schema])


def gravar_copia(origem: Path, destino: Path) -> None:
    """Grava em `destino` a cópia de carga de `origem`, lote a lote, com a mesma compressão."""
    with pq.ParquetFile(origem, pre_buffer=False, buffer_size=BLOCO_LEITURA_BYTES) as arquivo:
        compressao = arquivo.metadata.row_group(0).column(0).compression if arquivo.metadata.num_row_groups else "GZIP"
        schema = schema_de_carga(arquivo.schema_arrow)
        with pq.ParquetWriter(destino, schema, compression=compressao) as saida:
            for lote in arquivo.iter_batches(LINHAS_POR_LOTE):
                saida.write_table(pa.Table.from_batches([lote]).cast(schema))
