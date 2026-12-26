require "./spec_helper"

alias PQ = Arrow::Parquet

describe Arrow::Parquet do
  describe Arrow::Parquet::SplitBlockBloomFilter do
    it "achieves <= 2x target FPP on 50,000 keys with zero false negatives and 64-byte alignment" do
      ndv = 50_000_i64
      target_fpp = 0.01
      bf = PQ::SplitBlockBloomFilter.for_expected_ndv(ndv, target_fpp)

      (bf.blocks_ptr.address & 63_u64).should eq(0_u64)

      ndv.times { |i| bf.insert(i) }

      false_negatives = 0
      ndv.times do |i|
        false_negatives += 1 unless bf.might_contain?(i)
      end
      false_negatives.should eq(0)

      probes = 50_000_i64
      false_positives = 0
      probes.times do |i|
        false_positives += 1 if bf.might_contain?(ndv + i + 1_000_000_i64)
      end
      actual_fpp = false_positives.to_f64 / probes.to_f64
      actual_fpp.should be <= (target_fpp * 2.0)
    end

    it "matches official Apache Parquet XXH64 (seed=0) and Spark/parquet-mr SBBF fixture bit-for-bit" do
      PQ::Hasher.hash_string("").should eq(17241709254077376921_u64)

      [0_u64, 1_u64, 42_u64, 0x0102030405060708_u64, UInt64::MAX].each do |v|
        buf = Bytes.new(8)
        IO::ByteFormat::LittleEndian.encode(v, buf)
        PQ::Hasher.xxh64_u64(v).should eq(PQ::Hasher.xxh64_bytes(buf.to_unsafe, 8))
      end

      [0_u32, 1_u32, 42_u32, 0x01020304_u32, UInt32::MAX].each do |v|
        buf = Bytes.new(4)
        IO::ByteFormat::LittleEndian.encode(v, buf)
        PQ::Hasher.xxh64_u32(v).should eq(PQ::Hasher.xxh64_bytes(buf.to_unsafe, 4))
      end

      # Official Parquet SBBF fixture produced by parquet-mr / Spark for "a0".."a9"
      fixture = Bytes[
        200, 1, 80, 20, 64, 68, 8, 109, 6, 37, 4, 67, 144, 80, 96, 32,
        8, 132, 43, 33, 0, 5, 99, 65, 2, 0, 224, 44, 64, 78, 96, 4,
      ]
      loaded = PQ::SplitBlockBloomFilter.from_bytes(fixture)
      10.times { |i| loaded.might_contain?("a#{i}").should be_true }

      rebuilt = PQ::SplitBlockBloomFilter.new(32)
      10.times { |i| rebuilt.insert("a#{i}") }
      rebuilt.to_bytes.should eq(fixture)
    end

    it "supports bitwise OR merge!, binary serialization, and Arrow column insert/filter with zero leaks" do
      with_checked_pool do |pool|
        bf1 = PQ::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, 0.01)
        bf2 = PQ::SplitBlockBloomFilter.for_expected_ndv(1_000_i64, 0.01)
        500.times { |i| bf1.insert("left-#{i}") }
        500.times { |i| bf2.insert("right-#{i}") }
        bf1.merge!(bf2)

        raw = bf1.to_bytes
        raw.size.should eq(bf1.num_bytes)
        (raw.size % 32).should eq(0)
        restored = PQ::SplitBlockBloomFilter.from_bytes(raw)
        restored.set_bit_count.should eq(bf1.set_bit_count)
        500.times do |i|
          restored.might_contain?("left-#{i}").should be_true
          restored.might_contain?("right-#{i}").should be_true
        end

        bf = PQ::SplitBlockBloomFilter.for_expected_ndv(100_i64, 0.01)
        ["alpha", "beta", "long-out-of-line-string-match-key"].each { |s| bf.insert(s) }
        col = Arrow::Utf8ViewArray.from_nullable(
          ["alpha", "miss-1", "long-out-of-line-string-match-key", nil, "beta", "miss-long-out-of-line"],
          pool: pool,
        )
        sel = bf.filter_column(col, nil, pool: pool)
        begin
          ids = sel.to_a
          ids.includes?(0_u32).should be_true
          ids.includes?(2_u32).should be_true
          ids.includes?(4_u32).should be_true
          ids.includes?(3_u32).should be_false
        ensure
          sel.release
          col.release
        end
      end
    end
  end

  describe "Parquet Reader, Writer, Codecs, Metadata, and Pruning" do
    it "roundtrips Uncompressed and GZIP Parquet files via BatchStream with nulls, timestamps, booleans, and Utf8View strings" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("ts", Arrow::DataType.timestamp(Arrow::TimeUnit::Nanosecond, "UTC"), nullable: false),
          Arrow::Field.new("price", Arrow::DataType.float64, nullable: true),
          Arrow::Field.new("active", Arrow::DataType.boolean, nullable: true),
          Arrow::Field.new("region", Arrow::DataType.utf8_view, nullable: true),
        ])

        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
          Arrow::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64], pool: pool, data_type: schema[1].data_type),
          Arrow::Float64Array.from_nullable([10.5, nil, 30.25, 45.0], pool: pool),
          Arrow::BooleanArray.from_nullable([true, false, nil, true], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(["east", nil, "very-long-out-of-line-region-name", "west"], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          [PQ::Compression::Uncompressed, PQ::Compression::Gzip].each do |codec|
            io = IO::Memory.new
            opts = PQ::WriterOptions.new(compression: codec, row_group_size: 4)
            stream = Arrow::ArrayBatchStream.from_retained(schema, [batch])
            written = PQ::Writer.write_stream(stream, io, pool, opts)
            written.should eq(4_i64)

            raw_bytes = io.to_slice
            raw_bytes[0, 4].should eq("PAR1".to_slice)
            raw_bytes[raw_bytes.size - 4, 4].should eq("PAR1".to_slice)

            meta = PQ::Reader.read_metadata_from_bytes(raw_bytes)
            meta.to_arrow_schema.column_names.should eq(["id", "ts", "price", "active", "region"])
            meta.num_rows.should eq(4_i64)

            out = PQ::Reader.read_all(IO::Memory.new(raw_bytes, writable: false), pool: pool)
            begin
              out.size.should eq(1)
              b = out[0]
              b["id"].as(Arrow::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64])
              b["ts"].as(Arrow::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64, 400_i64])
              b["price"].as(Arrow::Float64Array).to_a.should eq([10.5, nil, 30.25, 45.0])
              b["active"].as(Arrow::BooleanArray).to_a.should eq([true, false, nil, true])
              b["region"].as(Arrow::Utf8ViewArray).to_a.should eq(["east", nil, "very-long-out-of-line-region-name", "west"])
            ensure
              out.each(&.release)
            end
          end
        ensure
          batch.release
        end
      end
    end

    it "prunes entire Parquet row groups using min/max statistics and pushes projections down" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("price", Arrow::DataType.float64, nullable: false),
          Arrow::Field.new("unused", Arrow::DataType.utf8_view, nullable: false),
        ])

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([1_i64, 2_i64], pool: pool),
          Arrow::Float64Array.from_values([5.0, 10.0], pool: pool),
          Arrow::Utf8ViewArray.from_values(["a", "b"], pool: pool),
        ] of Arrow::ColumnArray)
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([3_i64, 4_i64], pool: pool),
          Arrow::Float64Array.from_values([100.0, 110.0], pool: pool),
          Arrow::Utf8ViewArray.from_values(["c", "d"], pool: pool),
        ] of Arrow::ColumnArray)
        b3 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values([5_i64, 6_i64], pool: pool),
          Arrow::Float64Array.from_values([500.0, 600.0], pool: pool),
          Arrow::Utf8ViewArray.from_values(["e", "f"], pool: pool),
        ] of Arrow::ColumnArray)

        io = IO::Memory.new
        begin
          PQ::Writer.write_batches([b1, b2, b3], schema, io, pool, PQ::WriterOptions.new(row_group_size: 2))
        ensure
          b1.release
          b2.release
          b3.release
        end

        raw = io.to_slice
        meta = PQ::Reader.read_metadata_from_bytes(raw)
        meta.row_groups.size.should eq(3)

        metrics = PQ::ReadMetrics.new
        out = PQ::Reader.read_all(
          IO::Memory.new(raw, writable: false),
          pool: pool,
          projection: [0, 1],
          predicates: [PQ::RowGroupPredicate.gt("price", 250.0)],
          metrics: metrics,
        )
        begin
          metrics.row_groups_read.should eq(1)
          metrics.row_groups_pruned.should eq(2)
          out.size.should eq(1)
          out[0].schema.column_names.should eq(["id", "price"])
          out[0]["id"].as(Arrow::Int64Array).to_a.should eq([5_i64, 6_i64])
          out[0]["price"].as(Arrow::Float64Array).to_a.should eq([500.0, 600.0])
        ensure
          out.each(&.release)
        end
      end
    end

    it "roundtrips Zstd and pure-Crystal Snappy compressed Parquet files" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("msg", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("score", Arrow::DataType.float32, nullable: true),
        ])

        n = 512
        ids = Array(Int64).new(n) { |i| i.to_i64 }
        msgs = Array(String?).new(n) { |i| i % 17 == 0 ? nil : "observability-log-entry-service-#{i % 5}-repeated-pattern-abcdef0123456789" }
        scores = Array(Float32?).new(n) { |i| i % 11 == 0 ? nil : (i.to_f32 * 0.5_f32) }

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values(ids[0, 256], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(msgs[0, 256], pool: pool),
          Arrow::Float32Array.from_nullable(scores[0, 256], pool: pool),
        ] of Arrow::ColumnArray)
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::Int64Array.from_values(ids[256, 256], pool: pool),
          Arrow::Utf8ViewArray.from_nullable(msgs[256, 256], pool: pool),
          Arrow::Float32Array.from_nullable(scores[256, 256], pool: pool),
        ] of Arrow::ColumnArray)

        begin
          [PQ::Compression::Snappy, PQ::Compression::Zstd].each do |codec|
            io = IO::Memory.new
            opts = PQ::WriterOptions.new(compression: codec, row_group_size: 256)
            PQ::Writer.write_batches([b1, b2], schema, io, pool, opts).should eq(n.to_i64)

            raw = io.to_slice
            meta = PQ::Reader.read_metadata_from_bytes(raw)
            meta.num_rows.should eq(n.to_i64)
            meta.row_groups.size.should eq(2)
            meta.row_groups[0].columns[0].codec.should eq(codec)

            out = PQ::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool)
            begin
              got_ids = [] of Int64
              got_msgs = [] of String?
              got_scores = [] of Float32?
              out.each do |b|
                got_ids.concat(b["id"].as(Arrow::Int64Array).to_a.map(&.not_nil!))
                got_msgs.concat(b["msg"].as(Arrow::Utf8ViewArray).to_a)
                got_scores.concat(b["score"].as(Arrow::Float32Array).to_a)
              end
              got_ids.should eq(ids)
              got_msgs.should eq(msgs)
              got_scores.should eq(scores)
            ensure
              out.each(&.release)
            end
          end
        ensure
          b1.release
          b2.release
        end
      end
    end

    it "decodes external-style DictionaryPage (PLAIN_DICTIONARY / RLE_DICTIONARY) and DataPageV2 pages" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("svc", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("code", Arrow::DataType.int32, nullable: true),
          Arrow::Field.new("val", Arrow::DataType.int64, nullable: true),
        ])

        io = IO::Memory.new
        io.write(PQ::MAGIC)

        # Column 0: svc (DictionaryPage + DataPage V1 RLE_DICTIONARY, Snappy)
        svc_dict_off = io.pos.to_i64
        dict_strings = ["api", "billing", "auth"]
        dict_raw = IO::Memory.new
        dict_strings.each do |s|
          dict_raw.write_bytes(s.bytesize.to_i32, IO::ByteFormat::LittleEndian)
          dict_raw.write(s.to_slice)
        end
        dict_comp = PQ::SnappyCodec.compress(dict_raw.to_slice)
        d_hdr = PQ::PageHeader.new(
          uncompressed_page_size: dict_raw.size.to_i32,
          compressed_page_size: dict_comp.size,
          num_values: dict_strings.size,
          page_type: PQ::PageType::DictionaryPage,
          encoding: PQ::Encoding::Plain,
        )
        d_hdr.write_thrift(PQ::Thrift::Writer.new(io))
        io.write(dict_comp)

        svc_data_off = io.pos.to_i64
        svc_col_tmp = Arrow::Utf8ViewArray.from_nullable(["api", nil, "billing", "auth", "api", "billing"], pool: pool)
        p1_raw = IO::Memory.new
        PQ::RleDefLevels.encode(svc_col_tmp, p1_raw)
        svc_col_tmp.release
        PQ::RleDefLevels.encode_rle_hybrid_indices([0_u32, 1_u32, 2_u32, 0_u32, 1_u32], 2, p1_raw)
        p1_comp = PQ::SnappyCodec.compress(p1_raw.to_slice)
        p1_hdr = PQ::PageHeader.new(
          uncompressed_page_size: p1_raw.size.to_i32,
          compressed_page_size: p1_comp.size,
          num_values: 6,
          page_type: PQ::PageType::DataPage,
          encoding: PQ::Encoding::RleDictionary,
        )
        p1_hdr.write_thrift(PQ::Thrift::Writer.new(io))
        io.write(p1_comp)

        col0_meta = PQ::ColumnChunkMeta.new(
          physical_type: PQ::PhysicalType::ByteArray,
          encodings: [PQ::Encoding::RleDictionary, PQ::Encoding::Plain],
          path_in_schema: ["svc"],
          codec: PQ::Compression::Snappy,
          num_values: 6_i64,
          total_uncompressed_size: (dict_raw.size + p1_raw.size).to_i64,
          total_compressed_size: (dict_comp.size + p1_comp.size).to_i64,
          data_page_offset: svc_data_off,
          dictionary_page_offset: svc_dict_off,
        )

        # Column 1: code (DictionaryPage + DataPageV2 PLAIN_DICTIONARY, Zstd)
        code_dict_off = io.pos.to_i64
        cdict_raw = IO::Memory.new
        [200, 404, 500].each { |v| cdict_raw.write_bytes(v.to_i32, IO::ByteFormat::LittleEndian) }
        cdict_comp = PQ::ZstdCodec.compress(cdict_raw.to_slice)
        cd_hdr = PQ::PageHeader.new(
          uncompressed_page_size: cdict_raw.size.to_i32,
          compressed_page_size: cdict_comp.size,
          num_values: 3,
          page_type: PQ::PageType::DictionaryPage,
          encoding: PQ::Encoding::Plain,
        )
        cd_hdr.write_thrift(PQ::Thrift::Writer.new(io))
        io.write(cdict_comp)

        code_data_off = io.pos.to_i64
        code_tmp = Arrow::Int32Array.from_nullable([200, 500, nil, 404, 200, 200], pool: pool)
        def_prefixed = IO::Memory.new
        PQ::RleDefLevels.encode(code_tmp, def_prefixed)
        code_tmp.release
        def_raw_v2 = def_prefixed.to_slice[4..]

        idx_raw = IO::Memory.new
        PQ::RleDefLevels.encode_rle_hybrid_indices([0_u32, 2_u32, 1_u32, 0_u32, 0_u32], 2, idx_raw)
        idx_comp = PQ::ZstdCodec.compress(idx_raw.to_slice)

        p2_hdr = PQ::PageHeader.new(
          uncompressed_page_size: def_raw_v2.size + idx_raw.size.to_i32,
          compressed_page_size: def_raw_v2.size + idx_comp.size,
          num_values: 6,
          page_type: PQ::PageType::DataPageV2,
          encoding: PQ::Encoding::PlainDictionary,
          num_nulls: 1,
          num_rows: 6,
          definition_levels_byte_length: def_raw_v2.size,
          repetition_levels_byte_length: 0,
          is_compressed: true,
        )
        p2_hdr.write_thrift(PQ::Thrift::Writer.new(io))
        io.write(def_raw_v2)
        io.write(idx_comp)

        col1_meta = PQ::ColumnChunkMeta.new(
          physical_type: PQ::PhysicalType::Int32,
          encodings: [PQ::Encoding::PlainDictionary, PQ::Encoding::Plain],
          path_in_schema: ["code"],
          codec: PQ::Compression::Zstd,
          num_values: 6_i64,
          total_uncompressed_size: (cdict_raw.size + def_raw_v2.size + idx_raw.size).to_i64,
          total_compressed_size: (cdict_comp.size + def_raw_v2.size + idx_comp.size).to_i64,
          data_page_offset: code_data_off,
          dictionary_page_offset: code_dict_off,
        )

        # Column 2: val (DataPageV2 PLAIN, is_compressed = false)
        val_data_off = io.pos.to_i64
        val_tmp = Arrow::Int64Array.from_nullable([10_i64, 20_i64, 30_i64, nil, 50_i64, 60_i64], pool: pool)
        vdef_pref = IO::Memory.new
        PQ::RleDefLevels.encode(val_tmp, vdef_pref)
        val_tmp.release
        vdef_raw = vdef_pref.to_slice[4..]

        vplain = IO::Memory.new
        [10_i64, 20_i64, 30_i64, 50_i64, 60_i64].each { |v| vplain.write_bytes(v, IO::ByteFormat::LittleEndian) }
        p3_hdr = PQ::PageHeader.new(
          uncompressed_page_size: vdef_raw.size + vplain.size.to_i32,
          compressed_page_size: vdef_raw.size + vplain.size.to_i32,
          num_values: 6,
          page_type: PQ::PageType::DataPageV2,
          encoding: PQ::Encoding::Plain,
          num_nulls: 1,
          num_rows: 6,
          definition_levels_byte_length: vdef_raw.size,
          repetition_levels_byte_length: 0,
          is_compressed: false,
        )
        p3_hdr.write_thrift(PQ::Thrift::Writer.new(io))
        io.write(vdef_raw)
        io.write(vplain.to_slice)

        col2_meta = PQ::ColumnChunkMeta.new(
          physical_type: PQ::PhysicalType::Int64,
          encodings: [PQ::Encoding::Plain],
          path_in_schema: ["val"],
          codec: PQ::Compression::Zstd,
          num_values: 6_i64,
          total_uncompressed_size: (vdef_raw.size + vplain.size).to_i64,
          total_compressed_size: (vdef_raw.size + vplain.size).to_i64,
          data_page_offset: val_data_off,
        )

        schema_elems = [PQ::SchemaElement.new("schema", num_children: 3)]
        schema.fields.each { |f| schema_elems << PQ::SchemaElement.from_arrow_field(f) }
        rg = PQ::RowGroupMeta.new([col0_meta, col1_meta, col2_meta], 100_i64, 6_i64)
        fmeta = PQ::FileMetaData.new(schema_elems, 6_i64, [rg])
        footer_io = IO::Memory.new
        fmeta.write_thrift(PQ::Thrift::Writer.new(footer_io))
        io.write(footer_io.to_slice)
        io.write_bytes(footer_io.size.to_i32, IO::ByteFormat::LittleEndian)
        io.write(PQ::MAGIC)

        out = PQ::Reader.read_all(IO::Memory.new(io.to_slice, writable: false), pool: pool)
        begin
          out.size.should eq(1)
          out[0]["svc"].as(Arrow::Utf8ViewArray).to_a.should eq(["api", nil, "billing", "auth", "api", "billing"])
          out[0]["code"].as(Arrow::Int32Array).to_a.should eq([200, 500, nil, 404, 200, 200])
          out[0]["val"].as(Arrow::Int64Array).to_a.should eq([10_i64, 20_i64, 30_i64, nil, 50_i64, 60_i64])
        ensure
          out.each(&.release)
        end
      end
    end

    it "prunes row groups for UInt64, Float32, Int8/Int16, Boolean, AND/OR, and IN comparisons" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("u64", Arrow::DataType.uint64, nullable: false),
          Arrow::Field.new("f32", Arrow::DataType.float32, nullable: false),
          Arrow::Field.new("i8", Arrow::DataType.int8, nullable: false),
          Arrow::Field.new("i16", Arrow::DataType.int16, nullable: false),
          Arrow::Field.new("flag", Arrow::DataType.boolean, nullable: false),
        ])

        b1 = Arrow::RecordBatch.new(schema, [
          Arrow::UInt64Array.from_values([10_u64, 20_u64], pool: pool),
          Arrow::Float32Array.from_values([1.0_f32, 2.0_f32], pool: pool),
          Arrow::Int8Array.from_values([-10_i8, -5_i8], pool: pool),
          Arrow::Int16Array.from_values([100_i16, 200_i16], pool: pool),
          Arrow::BooleanArray.from_values([false, false], pool: pool),
        ] of Arrow::ColumnArray)
        b2 = Arrow::RecordBatch.new(schema, [
          Arrow::UInt64Array.from_values([1000_u64, 2000_u64], pool: pool),
          Arrow::Float32Array.from_values([50.0_f32, 60.0_f32], pool: pool),
          Arrow::Int8Array.from_values([20_i8, 30_i8], pool: pool),
          Arrow::Int16Array.from_values([5000_i16, 6000_i16], pool: pool),
          Arrow::BooleanArray.from_values([true, true], pool: pool),
        ] of Arrow::ColumnArray)

        io = IO::Memory.new
        begin
          PQ::Writer.write_batches([b1, b2], schema, io, pool, PQ::WriterOptions.new(row_group_size: 2))
        ensure
          b1.release
          b2.release
        end

        raw = io.to_slice
        meta = PQ::Reader.read_metadata_from_bytes(raw)
        meta.row_groups.size.should eq(2)
        rg0 = meta.row_groups[0]
        rg1 = meta.row_groups[1]

        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.gt("u64", 500_u64)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.gt("u64", 500_u64)]).should be_false

        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.gte("f32", 10.0_f32)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.gte("f32", 10.0_f32)]).should be_false

        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.gt("i8", 0_i32)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.lt("i8", 0_i32)]).should be_true

        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.gte("i16", 1000_i32)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.lt("i16", 1000_i32)]).should be_true

        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.eq("flag", true)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.eq("flag", true)]).should be_false
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.eq("flag", false)]).should be_true

        # OR combinator: only prunes when BOTH sides prune
        or_pred = PQ::RowGroupPredicate.or(
          PQ::RowGroupPredicate.gt("u64", 500_u64),
          PQ::RowGroupPredicate.eq("flag", true),
        )
        PQ::RowGroupPruner.can_prune?(rg0, schema, [or_pred]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [or_pred]).should be_false

        # IN list pruning
        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.in_list("u64", [500_u64, 1500_u64] of PQ::PredicateValue)]).should be_true
        PQ::RowGroupPruner.can_prune?(rg1, schema, [PQ::RowGroupPredicate.in_list("u64", [500_u64, 1500_u64] of PQ::PredicateValue)]).should be_false
      end
    end

    it "reads Parquet footers and selected row-group column chunks via RangeReadIO and CachingObjectStore without full object get()" do
      with_checked_pool do |pool|
        inner = ObjectStore::MemoryObjectStore.new
        schema = Arrow::Schema.new([
          Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("blob", Arrow::DataType.utf8_view, nullable: false),
        ])

        batches = (0...4).map do |rg_idx|
          base = rg_idx.to_i64 * 1000_i64
          ids = Array(Int64).new(500) { |i| base + i.to_i64 }
          blobs = Array(String).new(500) { |i| "unprojected-row-group-#{rg_idx}-row-#{i}-#{"z" * 120}" }
          Arrow::RecordBatch.new(schema, [
            Arrow::Int64Array.from_values(ids, pool: pool),
            Arrow::Utf8ViewArray.from_values(blobs, pool: pool),
          ] of Arrow::ColumnArray)
        end

        begin
          PQ::Writer.write_to_store(
            inner,
            "remote.parquet",
            batches,
            schema,
            pool,
            PQ::WriterOptions.new(compression: PQ::Compression::Uncompressed, row_group_size: 500),
          )
        ensure
          batches.each(&.release)
        end

        range_store = RangeOnlyParquetStore.new(inner)
        meta = PQ::Reader.read_metadata(range_store, "remote.parquet")
        meta.row_groups.size.should eq(4)
        range_store.full_get_calls.should eq(0)

        total_size = inner.head_size("remote.parquet")
        metrics = PQ::ReadMetrics.new
        out = PQ::Reader.read_all(
          range_store,
          "remote.parquet",
          pool: pool,
          projection: [0],
          predicates: [PQ::RowGroupPredicate.gte("id", 3000_i64)],
          metadata: meta,
          metrics: metrics,
        )
        begin
          metrics.row_groups_read.should eq(1)
          metrics.row_groups_pruned.should eq(3)
          out.size.should eq(1)
          out[0].row_count.should eq(500)
          out[0]["id"].as(Arrow::Int64Array).raw_value(0).should eq(3000_i64)
          out[0]["id"].as(Arrow::Int64Array).raw_value(499).should eq(3499_i64)
        ensure
          out.each(&.release)
        end

        range_store.full_get_calls.should eq(0)
        range_store.range_get_calls.should be > 0
        range_store.range_bytes_read.should be < (total_size // 2)

        # CachingObjectStore metadata reads + read_metadata_if_exists
        cached_store = ObjectStore::CachingObjectStore.new(inner, block_size: 4096)
        meta1 = PQ::Reader.read_metadata(cached_store, "remote.parquet")
        meta1.row_groups.size.should eq(4)
        misses_after_first = cached_store.cache_misses

        meta2 = PQ::Reader.read_metadata(cached_store, "remote.parquet")
        meta2.row_groups.size.should eq(4)
        cached_store.cache_misses.should eq(misses_after_first)
        cached_store.cache_hits.should be > 0_i64

        PQ::Reader.read_metadata_if_exists(cached_store, "does_not_exist.parquet").should be_nil
        PQ::Reader.read_metadata_if_exists(cached_store, "remote.parquet").should_not be_nil
      end
    end

    it "uses official parquet.thrift ConvertedType enum values for unsigned and signed integers" do
      PQ::ConvertedType::Utf8.value.should eq(0)
      PQ::ConvertedType::Date.value.should eq(6)
      PQ::ConvertedType::TimestampMillis.value.should eq(9)
      PQ::ConvertedType::TimestampMicros.value.should eq(10)
      PQ::ConvertedType::UInt8.value.should eq(11)
      PQ::ConvertedType::UInt16.value.should eq(12)
      PQ::ConvertedType::UInt32.value.should eq(13)
      PQ::ConvertedType::UInt64.value.should eq(14)
      PQ::ConvertedType::Int8.value.should eq(15)
      PQ::ConvertedType::Int16.value.should eq(16)
      PQ::ConvertedType::Int32.value.should eq(17)
      PQ::ConvertedType::Int64.value.should eq(18)
    end

    it "roundtrips BinaryView, Dictionary encoding (including single-entry bit_width=0), DataPageV2, and emits column_orders" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("u64", Arrow::DataType.uint64, nullable: true),
          Arrow::Field.new("str", Arrow::DataType.utf8_view, nullable: true),
          Arrow::Field.new("bin", Arrow::DataType.binary_view, nullable: true),
          Arrow::Field.new("only_one", Arrow::DataType.utf8_view, nullable: true),
        ])

        bin_col = Arrow::BinaryViewArray.from_nullable(
          [Bytes[0x00_u8, 0xFF_u8, 0xFE_u8], nil, Bytes[0xDE_u8, 0xAD_u8, 0xBE_u8, 0xEF_u8], Bytes[0x00_u8, 0xFF_u8, 0xFE_u8]],
          pool: pool,
        )

        batch = Arrow::RecordBatch.new(schema, [
          Arrow::UInt64Array.from_nullable([0_u64, 18_000_000_000_000_000_000_u64, nil, 42_u64], pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable(["alpha", nil, "alpha", "beta"], pool: pool).as(Arrow::ColumnArray),
          bin_col.as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable(["singleton", nil, "singleton", nil], pool: pool).as(Arrow::ColumnArray),
        ])

        begin
          rle_io = IO::Memory.new
          PQ::RleDefLevels.encode_rle_hybrid_indices([0_u32, 0_u32], 0, rle_io)
          rle_io.to_slice.should eq(Bytes[0_u8, 4_u8])

          [
            {PQ::Compression::Uncompressed, true, 1},
            {PQ::Compression::Snappy, true, 2},
            {PQ::Compression::Zstd, false, 2},
            {PQ::Compression::Zstd, true, 2},
          ].each do |(codec, use_dict, page_ver)|
            io = IO::Memory.new
            opts = PQ::WriterOptions.new(
              compression: codec,
              row_group_size: 4,
              use_dictionary: use_dict,
              data_page_version: page_ver,
            )
            PQ::Writer.write_batches([batch], schema, io, pool, opts).should eq(4_i64)

            raw = io.to_slice
            footer_len = IO::ByteFormat::LittleEndian.decode(Int32, raw[raw.size - 8, 4])
            footer_bytes = raw[raw.size - 8 - footer_len, footer_len]
            has_column_orders = false
            tr = PQ::Thrift::Reader.new(IO::Memory.new(footer_bytes, writable: false))
            tr.read_struct do |fid, wt|
              if fid == 7
                _, sz = tr.read_list_header
                sz.should eq(4)
                sz.times { tr.skip(PQ::Thrift::STRUCT) }
                has_column_orders = true
              else
                tr.skip(wt)
              end
            end
            has_column_orders.should be_true

            meta = PQ::Reader.read_metadata_from_bytes(raw)
            dec_schema = meta.to_arrow_schema
            dec_schema[0].data_type.should eq(Arrow::DataType.uint64)
            dec_schema[1].data_type.should eq(Arrow::DataType.utf8_view)
            dec_schema[2].data_type.should eq(Arrow::DataType.binary_view)
            dec_schema[3].data_type.should eq(Arrow::DataType.utf8_view)

            if use_dict
              meta.row_groups[0].columns[0].dictionary_page_offset.should_not be_nil
              meta.row_groups[0].columns[2].dictionary_page_offset.should_not be_nil
            end

            out = PQ::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool)
            begin
              out.size.should eq(1)
              b = out[0]
              b["u64"].as(Arrow::UInt64Array).to_a.should eq([0_u64, 18_000_000_000_000_000_000_u64, nil, 42_u64])
              b["str"].as(Arrow::Utf8ViewArray).to_a.should eq(["alpha", nil, "alpha", "beta"])
              dec_bin = b["bin"].as(Arrow::BinaryViewArray)
              dec_bin.raw_bytes(0).should eq(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
              dec_bin.null?(1).should be_true
              dec_bin.raw_bytes(2).should eq(Bytes[0xDE_u8, 0xAD_u8, 0xBE_u8, 0xEF_u8])
              dec_bin.raw_bytes(3).should eq(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
              b["only_one"].as(Arrow::Utf8ViewArray).to_a.should eq(["singleton", nil, "singleton", nil])
            ensure
              out.each(&.release)
            end
          end
        ensure
          batch.release
        end
      end
    end

    it "decodes Parquet v2 LogicalType annotations (STRING, DATE, TIMESTAMP, INTEGER) without legacy ConvertedType" do
      str_io = IO::Memory.new
      w = PQ::Thrift::Writer.new(str_io)
      w.write_struct_begin
      w.write_i32_field(1_i16, PQ::PhysicalType::ByteArray.value)
      w.write_i32_field(3_i16, PQ::Repetition::Optional.value)
      w.write_string_field(4_i16, "v2_str")
      w.write_struct_field_begin(10_i16) # LogicalType
      w.write_struct_field_begin(1_i16)  # StringType {}
      w.write_struct_end
      w.write_struct_end
      w.write_struct_end
      se_str = PQ::SchemaElement.read_thrift(
        PQ::Thrift::Reader.new(IO::Memory.new(str_io.to_slice, writable: false))
      )
      se_str.to_arrow_field.data_type.should eq(Arrow::DataType.utf8_view)

      bin_io = IO::Memory.new
      bw = PQ::Thrift::Writer.new(bin_io)
      bw.write_struct_begin
      bw.write_i32_field(1_i16, PQ::PhysicalType::ByteArray.value)
      bw.write_i32_field(3_i16, PQ::Repetition::Optional.value)
      bw.write_string_field(4_i16, "raw_bin")
      bw.write_struct_end
      se_bin = PQ::SchemaElement.read_thrift(
        PQ::Thrift::Reader.new(IO::Memory.new(bin_io.to_slice, writable: false))
      )
      se_bin.to_arrow_field.data_type.should eq(Arrow::DataType.binary_view)
    end

    it "encodes and decodes Apache Parquet spec-compliant BloomFilterHeader and ColumnMetaData fields 14 & 15" do
      hdr_io = IO::Memory.new
      hdr = PQ::BloomFilterHeader.new(32)
      hdr.write_thrift(PQ::Thrift::Writer.new(hdr_io))
      wire = hdr_io.to_slice

      expected = Bytes[
        0x15_u8, 0x40_u8,
        0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
        0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
        0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
        0x00_u8,
      ]
      wire.should eq(expected)

      decoded = PQ::BloomFilterHeader.read_thrift(
        PQ::Thrift::Reader.new(IO::Memory.new(wire, writable: false))
      )
      decoded.num_bytes.should eq(32)
      decoded.algorithm.should eq(PQ::BloomFilterAlgorithm::SplitBlock)
      decoded.hash.should eq(PQ::BloomFilterHash::XxHash)
      decoded.compression.should eq(PQ::BloomFilterCompression::Uncompressed)
      decoded.supported?.should be_true

      col_io = IO::Memory.new
      cm = PQ::ColumnChunkMeta.new(
        physical_type: PQ::PhysicalType::ByteArray,
        encodings: [PQ::Encoding::Plain],
        path_in_schema: ["trace_id"],
        codec: PQ::Compression::Snappy,
        num_values: 100_i64,
        total_uncompressed_size: 4096_i64,
        total_compressed_size: 2048_i64,
        data_page_offset: 4_i64,
        bloom_filter_offset: 2052_i64,
        bloom_filter_length: 1039,
      )
      cm.write_thrift(PQ::Thrift::Writer.new(col_io))
      cm2 = PQ::ColumnChunkMeta.read_thrift(
        PQ::Thrift::Reader.new(IO::Memory.new(col_io.to_slice, writable: false))
      )
      cm2.bloom_filter_offset.should eq(2052_i64)
      cm2.bloom_filter_length.should eq(1039)
    end

    it "prunes 4 of 5 overlapping-min/max row groups via Parquet Split-Block Bloom Filters for = and IN predicates with caching" do
      with_checked_pool do |pool|
        inner = ObjectStore::MemoryObjectStore.new
        schema = Arrow::Schema.new([
          Arrow::Field.new("trace_id", Arrow::DataType.utf8_view, nullable: false),
          Arrow::Field.new("span_id", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("payload", Arrow::DataType.utf8_view, nullable: true),
        ])

        rg_count = 5
        rg_rows = 200
        batches = Array(Arrow::RecordBatch).new(rg_count) do |g|
          trace_ids = Array(String).new(rg_rows) do |i|
            if i == 0
              "00000000-0000-0000-0000-000000000000"
            elsif i == rg_rows - 1
              "ffffffff-ffff-ffff-ffff-ffffffffffff"
            else
              "#{g.to_s(16).rjust(8, '0')}-#{i.to_s(16).rjust(4, '0')}-4000-8000-#{(g * 100_000 + i).to_s(16).rjust(12, '0')}"
            end
          end
          span_ids = Array(Int64).new(rg_rows) do |i|
            if i == 0
              0_i64
            elsif i == rg_rows - 1
              1_000_000_000_i64
            else
              (g + 1).to_i64 * 10_000_i64 + i.to_i64
            end
          end
          payloads = Array(String?).new(rg_rows) { |i| i % 20 == 0 ? nil : "span-payload-rg#{g}-row#{i}-#{"x" * 32}" }

          Arrow::RecordBatch.new(schema, [
            Arrow::Utf8ViewArray.from_values(trace_ids, pool: pool).as(Arrow::ColumnArray),
            Arrow::Int64Array.from_values(span_ids, pool: pool).as(Arrow::ColumnArray),
            Arrow::Utf8ViewArray.from_nullable(payloads, pool: pool).as(Arrow::ColumnArray),
          ])
        end

        opts = PQ::WriterOptions.new(
          compression: PQ::Compression::Snappy,
          row_group_size: rg_rows,
          bloom_filter_columns: ["trace_id", "span_id"],
          bloom_filter_fpp: 0.001,
        )
        begin
          PQ::Writer.write_to_store(inner, "traces_bloom.parquet", batches, schema, pool, opts).should eq((rg_count * rg_rows).to_i64)
        ensure
          batches.each(&.release)
        end

        range_store = RangeOnlyParquetStore.new(inner)
        bloom_cache = PQ::BloomFilterCache.new
        meta = PQ::Reader.read_metadata(range_store, "traces_bloom.parquet")
        meta.row_groups.size.should eq(5)
        meta.row_groups.each do |rg|
          rg.columns[0].bloom_filter_offset.should_not be_nil
          rg.columns[0].bloom_filter_length.should_not be_nil
          rg.columns[1].bloom_filter_offset.should_not be_nil
          rg.columns[1].bloom_filter_length.should_not be_nil
          rg.columns[2].bloom_filter_offset.should be_nil
          rg.columns[2].bloom_filter_length.should be_nil
        end

        # Target UUID lives strictly in row group 3; min/max ranges overlap 100% across all 5 row groups
        target_rg3 = "00000003-002a-4000-8000-#{(3 * 100_000 + 42).to_s(16).rjust(12, '0')}"
        eq_pred = PQ::RowGroupPredicate.eq("trace_id", target_rg3)
        meta.row_groups.each do |rg|
          PQ::RowGroupPruner.can_prune?(rg, schema, [eq_pred]).should be_false
        end

        # 1. Equality (=) predicate: Bloom filter prunes 4 of 5 row groups!
        m1 = PQ::ReadMetrics.new
        out1 = PQ::Reader.read_all(
          range_store,
          "traces_bloom.parquet",
          pool: pool,
          projection: [0, 1],
          predicates: [eq_pred],
          bloom_cache: bloom_cache,
          metadata: meta,
          metrics: m1,
        )
        begin
          m1.row_groups_read.should eq(1)
          m1.row_groups_pruned.should eq(4)
          m1.bloom_pruned.should eq(4)
          out1.size.should eq(1)
          out1[0].row_count.should eq(rg_rows)
        ensure
          out1.each(&.release)
        end
        range_store.full_get_calls.should eq(0)
        misses_after_q1 = bloom_cache.misses
        misses_after_q1.should eq(5_i64)

        # 2. Second query hits in-memory BloomFilterCache with zero additional Bloom I/O
        target_rg1 = "00000001-0007-4000-8000-#{(1 * 100_000 + 7).to_s(16).rjust(12, '0')}"
        target_rg4 = "00000004-0063-4000-8000-#{(4 * 100_000 + 99).to_s(16).rjust(12, '0')}"
        m2 = PQ::ReadMetrics.new
        out2 = PQ::Reader.read_all(
          range_store,
          "traces_bloom.parquet",
          pool: pool,
          projection: [0, 1],
          predicates: [PQ::RowGroupPredicate.in_list("trace_id", [target_rg1, target_rg4] of PQ::PredicateValue)],
          bloom_cache: bloom_cache,
          metadata: meta,
          metrics: m2,
        )
        begin
          m2.row_groups_read.should eq(2)
          m2.row_groups_pruned.should eq(3)
          m2.bloom_pruned.should eq(3)
          bloom_cache.misses.should eq(misses_after_q1)
          bloom_cache.hits.should be >= 5_i64
        ensure
          out2.each(&.release)
        end

        # 3. IN (...) with absent values prunes all 5 of 5 row groups!
        m3 = PQ::ReadMetrics.new
        out3 = PQ::Reader.read_all(
          range_store,
          "traces_bloom.parquet",
          pool: pool,
          projection: [0],
          predicates: [PQ::RowGroupPredicate.in_list("trace_id", ["99999999-0000-4000-8000-000000000001", "99999999-0000-4000-8000-000000000002"] of PQ::PredicateValue)],
          bloom_cache: bloom_cache,
          metadata: meta,
          metrics: m3,
        )
        begin
          m3.row_groups_read.should eq(0)
          m3.bloom_pruned.should eq(5)
          out3.size.should eq(0)
        ensure
          out3.each(&.release)
        end

        # 4. Equality (=) on Int64 `span_id` prunes 4 of 5 row groups via SBBF!
        m4 = PQ::ReadMetrics.new
        out4 = PQ::Reader.read_all(
          range_store,
          "traces_bloom.parquet",
          pool: pool,
          projection: [1],
          predicates: [PQ::RowGroupPredicate.eq("span_id", 30_015_i64)],
          bloom_cache: bloom_cache,
          metadata: meta,
          metrics: m4,
        )
        begin
          m4.row_groups_read.should eq(1)
          m4.bloom_pruned.should eq(4)
          out4.size.should eq(1)
        ensure
          out4.each(&.release)
        end
        range_store.full_get_calls.should eq(0)
      end
    end

    it "roundtrips pointer-based Snappy codec across edge cases (empty, tiny, offset=1 RLE, short overlap, long matches, random)" do
      codec = PQ::SnappyCodec
      cases = [
        Bytes.empty,
        "a".to_slice,
        "hello!".to_slice,
        ("A" * 4096).to_slice,
        ("ab" * 2048).to_slice,
        ("abc" * 1500).to_slice,
        ("abcd1234" * 1000).to_slice,
        ("the-quick-brown-fox-jumps-over-" * 200).to_slice,
        Bytes.new(8192) { |i| ((i.to_u32 &* 2654435761_u32) >> 24).to_u8 },
      ]

      cases.each do |input|
        comp = codec.compress(input)
        codec.uncompressed_length(comp).should eq(input.size)
        codec.decompress(comp).should eq(input)

        if input.size > 0
          dst = Bytes.new(input.size)
          written = codec.decompress_into(comp, dst.to_unsafe, dst.size)
          written.should eq(input.size)
          dst.should eq(input)
        end
      end
    end

    it "roundtrips multi-word nullable PLAIN/Dictionary columns, high-cardinality fallback, float NaN pruning soundness, and Reader.read_all limits" do
      with_checked_pool do |pool|
        schema = Arrow::Schema.new([
          Arrow::Field.new("i8", Arrow::DataType.int8, nullable: true),
          Arrow::Field.new("i16", Arrow::DataType.int16, nullable: true),
          Arrow::Field.new("u8", Arrow::DataType.uint8, nullable: true),
          Arrow::Field.new("u16", Arrow::DataType.uint16, nullable: true),
          Arrow::Field.new("f64", Arrow::DataType.float64, nullable: true),
          Arrow::Field.new("hi_card", Arrow::DataType.int64, nullable: false),
          Arrow::Field.new("tag", Arrow::DataType.utf8_view, nullable: true),
        ])

        # 600 rows spans > 9 64-bit validity words: all-valid word, all-null word, mixed words, trailing word
        n = 600
        is_null = ->(i : Int32) { (i >= 64 && i < 128) || (i >= 192 && i % 5 == 0) }
        i8_vals = Array(Int8?).new(n) { |i| is_null.call(i) ? nil : ((i % 7) - 3).to_i8 }
        i16_vals = Array(Int16?).new(n) { |i| is_null.call(i) ? nil : ((i % 9) * 100 - 400).to_i16 }
        u8_vals = Array(UInt8?).new(n) { |i| is_null.call(i) ? nil : (i % 5).to_u8 }
        u16_vals = Array(UInt16?).new(n) { |i| is_null.call(i) ? nil : ((i % 6) * 1000).to_u16 }
        f64_vals = Array(Float64?).new(n) do |i|
          if is_null.call(i)
            nil
          elsif i == 10
            Float64::NAN
          elsif i == 11
            -0.0_f64
          else
            5.0_f64
          end
        end
        hi_vals = Array(Int64).new(n) { |i| i.to_i64 } # 100% unique, > ABORT_MIN_SEEN -> PLAIN fallback
        tag_vals = Array(String?).new(n) do |i|
          if is_null.call(i)
            nil
          elsif i % 2 == 0
            "short"
          else
            "out-of-line-dictionary-entry-#{i % 4}"
          end
        end

        batch = Arrow::RecordBatch.new(schema, [
          Arrow::Int8Array.from_nullable(i8_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::Int16Array.from_nullable(i16_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::UInt8Array.from_nullable(u8_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::UInt16Array.from_nullable(u16_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::Float64Array.from_nullable(f64_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::Int64Array.from_values(hi_vals, pool: pool).as(Arrow::ColumnArray),
          Arrow::Utf8ViewArray.from_nullable(tag_vals, pool: pool).as(Arrow::ColumnArray),
        ])

        io = IO::Memory.new
        begin
          opts = PQ::WriterOptions.new(
            compression: PQ::Compression::Zstd,
            row_group_size: n,
            use_dictionary: true,
          )
          PQ::Writer.write_batches([batch], schema, io, pool, opts).should eq(n.to_i64)
        ensure
          batch.release
        end

        raw = io.to_slice
        meta = PQ::Reader.read_metadata_from_bytes(raw)
        rg0 = meta.row_groups[0]
        # Low-cardinality columns use dictionary pages; high-cardinality Int64 falls back to PLAIN
        rg0.columns[0].dictionary_page_offset.should_not be_nil
        rg0.columns[4].dictionary_page_offset.should_not be_nil
        rg0.columns[5].dictionary_page_offset.should be_nil
        rg0.columns[6].dictionary_page_offset.should_not be_nil

        # f64 has NaN, which other readers may count as the largest value or not at
        # all, so there are no bounds.
        rg0.columns[4].statistics.not_nil!.min_value.should be_nil
        rg0.columns[4].statistics.not_nil!.max_value.should be_nil
        rg0.columns[4].statistics.not_nil!.nan_count.should eq(f64_vals.count { |v| v.try(&.nan?) })
        PQ::RowGroupPruner.can_prune?(rg0, schema, [PQ::RowGroupPredicate.gt("f64", 10.0)]).should be_false

        # Constant float column with hidden NaN must NOT prune `!=` or `NOT IN`
        const_schema = Arrow::Schema.new([Arrow::Field.new("x", Arrow::DataType.float64, nullable: false)])
        const_batch = Arrow::RecordBatch.new(const_schema, [
          Arrow::Float64Array.from_values([5.0, Float64::NAN, 5.0], pool: pool).as(Arrow::ColumnArray),
        ])
        const_io = IO::Memory.new
        begin
          PQ::Writer.write_batches([const_batch], const_schema, const_io, pool)
        ensure
          const_batch.release
        end
        const_meta = PQ::Reader.read_metadata_from_bytes(const_io.to_slice)
        PQ::RowGroupPruner.can_prune?(const_meta.row_groups[0], const_schema, [PQ::RowGroupPredicate.neq("x", 5.0)]).should be_false
        PQ::RowGroupPruner.can_prune?(const_meta.row_groups[0], const_schema, [PQ::RowGroupPredicate.not_in_list("x", [5.0] of PQ::PredicateValue)]).should be_false
        PQ::RowGroupPruner.can_prune?(const_meta.row_groups[0], const_schema, [PQ::RowGroupPredicate.eq("x", 5.0).not]).should be_false
        PQ::RowGroupPruner.can_prune?(const_meta.row_groups[0], const_schema, [PQ::RowGroupPredicate.gt("x", 10.0)]).should be_false

        # Full roundtrip check
        out = PQ::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool)
        begin
          out.size.should eq(1)
          b = out[0]
          b["i8"].as(Arrow::Int8Array).to_a.should eq(i8_vals)
          b["i16"].as(Arrow::Int16Array).to_a.should eq(i16_vals)
          b["u8"].as(Arrow::UInt8Array).to_a.should eq(u8_vals)
          b["u16"].as(Arrow::UInt16Array).to_a.should eq(u16_vals)
          b["hi_card"].as(Arrow::Int64Array).to_a.should eq(hi_vals)
          b["tag"].as(Arrow::Utf8ViewArray).to_a.should eq(tag_vals)
          got_f64 = b["f64"].as(Arrow::Float64Array)
          got_f64.raw_value(10).nan?.should be_true
          got_f64.raw_value(11).unsafe_as(UInt64).should eq((-0.0_f64).unsafe_as(UInt64))
          got_f64.raw_value(0).should eq(5.0_f64)
          got_f64.null?(64).should be_true
        ensure
          out.each(&.release)
        end

        # Reader.read_all(io, limit: ...) including limit: 0 and partial limit
        PQ::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool, limit: 0_i64).should be_empty
        lim_metrics = PQ::ReadMetrics.new
        limited = PQ::Reader.read_all(IO::Memory.new(raw, writable: false), pool: pool, limit: 25_i64, metrics: lim_metrics)
        begin
          limited.size.should eq(1)
          limited[0].row_count.should eq(25)
          lim_metrics.rows_read.should eq(25_i64)
          lim_metrics.row_groups_read.should eq(1_i64)
        ensure
          limited.each(&.release)
        end
      end
    end
  end
end

private class RangeOnlyParquetStore
  include ObjectStore

  getter full_get_calls = 0
  getter range_get_calls = 0
  getter range_bytes_read = 0_i64

  def initialize(@inner : ObjectStore::MemoryObjectStore)
  end

  def get(path : String) : Bytes
    @full_get_calls += 1
    raise "RangeOnlyParquetStore#get must NOT be called (use RangeReadIO)"
  end

  def get_range(path : String, offset : Int64, length : Int64) : Bytes
    @range_get_calls += 1
    bytes = @inner.get_range(path, offset, length)
    @range_bytes_read += bytes.size.to_i64
    bytes
  end

  def head_size(path : String) : Int64
    @inner.head_size(path)
  end

  def open_read_io(path : String) : IO
    ObjectStore::RangeReadIO.new(self, path, chunk_size: 4096)
  end

  def put(path : String, data : Bytes) : Nil
    @inner.put(path, data)
  end

  def list(prefix : String = "") : Array(String)
    @inner.list(prefix)
  end

  def exists?(path : String) : Bool
    @inner.exists?(path)
  end

  def delete(path : String) : Nil
    @inner.delete(path)
  end
end
