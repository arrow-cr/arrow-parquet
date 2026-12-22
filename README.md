# arrow-parquet

Pure-Crystal Apache Parquet 1.0/2.0 reader, writer, compression codecs, and Split-Block Bloom Filter (`Arrow::Parquet`):

- `Arrow::Parquet::SplitBlockBloomFilter` & `Hasher`: Spec-compliant 256-bit cache-line-aligned Parquet SBBF + XXH64 (seed = 0)
- `Arrow::Parquet::Thrift`: Apache Thrift Compact Protocol (`TCompactProtocol`) reader/writer
- `Arrow::Parquet::FileMetaData`, `RowGroupMeta`, `ColumnChunkMeta`, `SchemaElement`, `PageHeader`, `BloomFilterHeader`: Full Parquet metadata codecs
- `Arrow::Parquet::SnappyCodec` & `ZstdCodec`: Pure-Crystal Snappy and pooled libzstd codecs (plus Gzip and Uncompressed)
- `Arrow::Parquet::Writer` & `WriterOptions`: Streaming `Arrow::BatchStream`, `Array(Arrow::RecordBatch)`, and `ObjectStore` writer with DataPage V1/V2, Dictionary encoding, `column_orders`, and SBBF emission
- `Arrow::Parquet::Reader`, `BloomFilterCache`, `RowGroupPredicate`, `RowGroupPruner`: Tail-range footer reading, column projection pushdown, row-group min/max & SBBF pruning, and off-GC `Arrow::RecordBatch` decoding
