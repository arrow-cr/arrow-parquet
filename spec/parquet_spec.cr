require "./spec_helper"

describe "Querious Native Apache Parquet Reader & Writer" do
  it "roundtrips GZIP and Uncompressed Parquet files with nulls, timestamps, booleans, and Utf8View strings" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("ts", Querious::Columnar::DataType.timestamp(Querious::Columnar::TimeUnit::Nanosecond, "UTC"), nullable: false),
        Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: true),
        Querious::Columnar::Field.new("active", Querious::Columnar::DataType.boolean, nullable: true),
        Querious::Columnar::Field.new("region", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64, 3_i64, 4_i64], pool: pool),
        Querious::Columnar::Int64Array.from_values([100_i64, 200_i64, 300_i64, 400_i64], pool: pool, data_type: schema[1].data_type),
        Querious::Columnar::Float64Array.from_nullable([10.5, nil, 30.25, 45.0], pool: pool),
        Querious::Columnar::BooleanArray.from_nullable([true, false, nil, true], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(["east", nil, "very-long-out-of-line-region-name", "west"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src_tbl = session.register_batches("src", schema, [batch])

      [Querious::IOFormat::Parquet::Compression::Uncompressed, Querious::IOFormat::Parquet::Compression::Gzip].each do |codec|
        uri = "mem://test_#{codec}.parquet"
        opts = Querious::IOFormat::Parquet::WriterOptions.new(compression: codec, row_group_size: 4)
        written = session.write_parquet(session.sql("SELECT * FROM src"), uri, opts)
        written.should eq(4_i64)

        # Verify valid PAR1 leading and trailing magic bytes
        store, path = session.object_stores.resolve(uri)
        raw_bytes = store.get(path)
        raw_bytes[0, 4].should eq("PAR1".to_slice)
        raw_bytes[raw_bytes.size - 4, 4].should eq("PAR1".to_slice)

        pq_tbl = session.register_parquet("pq_#{codec}", uri)
        pq_tbl.schema.column_names.should eq(["id", "ts", "price", "active", "region"])
        pq_tbl.metadata.num_rows.should eq(4_i64)

        out = session.collect(session.sql("SELECT * FROM pq_#{codec}"))
        out.size.should eq(1)
        b = out[0]
        b["id"].as(Querious::Columnar::Int64Array).to_a.should eq([1_i64, 2_i64, 3_i64, 4_i64])
        b["ts"].as(Querious::Columnar::Int64Array).to_a.should eq([100_i64, 200_i64, 300_i64, 400_i64])
        b["price"].as(Querious::Columnar::Float64Array).to_a.should eq([10.5, nil, 30.25, 45.0])
        b["active"].as(Querious::Columnar::BooleanArray).to_a.should eq([true, false, nil, true])
        b["region"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["east", nil, "very-long-out-of-line-region-name", "west"])
        out.each(&.release)
      end

      src_tbl.release
    end
  end

  it "prunes entire Parquet row groups using min/max statistics and pushes projections down" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("price", Querious::Columnar::DataType.float64, nullable: false),
        Querious::Columnar::Field.new("unused", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      # 3 distinct sorted row groups: prices [1..10], [100..110], [500..600]
      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([1_i64, 2_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([5.0, 10.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["a", "b"], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([3_i64, 4_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([100.0, 110.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["c", "d"], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b3 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values([5_i64, 6_i64], pool: pool),
        Querious::Columnar::Float64Array.from_values([500.0, 600.0], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_values(["e", "f"], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src = session.register_batches("src", schema, [b1, b2, b3])
      opts = Querious::IOFormat::Parquet::WriterOptions.new(row_group_size: 2)
      session.write_parquet(session.sql("SELECT * FROM src"), "mem://partitioned.parquet", opts)

      pq = session.register_parquet("pq_sales", "mem://partitioned.parquet")
      pq.metadata.row_groups.size.should eq(3)

      query = session.sql("SELECT id, price FROM pq_sales WHERE price > 250.0")
      phys = session.create_physical_plan(query)
      explained = phys.explain

      # Row groups 1 and 2 (max 10.0 and 110.0) MUST be pruned; `unused` MUST be projected out!
      explained.should contain("row_groups=1/3")
      explained.should contain("pruned=2")
      explained.should contain("projection=[id, price]")

      out = session.collect(query)
      out.size.should eq(1)
      out[0]["id"].as(Querious::Columnar::Int64Array).to_a.should eq([5_i64, 6_i64])
      out[0]["price"].as(Querious::Columnar::Float64Array).to_a.should eq([500.0, 600.0])

      out.each(&.release)
      src.release
    end
  end

  it "roundtrips Zstd and pure-Crystal Snappy compressed Parquet files" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("msg", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("score", Querious::Columnar::DataType.float32, nullable: true),
      ])

      n = 512
      ids = Array(Int64).new(n) { |i| i.to_i64 }
      msgs = Array(String?).new(n) { |i| i % 17 == 0 ? nil : "observability-log-entry-service-#{i % 5}-repeated-pattern-abcdef0123456789" }
      scores = Array(Float32?).new(n) { |i| i % 11 == 0 ? nil : (i.to_f32 * 0.5_f32) }

      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values(ids[0, 256], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(msgs[0, 256], pool: pool),
        Querious::Columnar::Float32Array.from_nullable(scores[0, 256], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::Int64Array.from_values(ids[256, 256], pool: pool),
        Querious::Columnar::Utf8ViewArray.from_nullable(msgs[256, 256], pool: pool),
        Querious::Columnar::Float32Array.from_nullable(scores[256, 256], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src = session.register_batches("src_comp", schema, [b1, b2])

      [
        Querious::IOFormat::Parquet::Compression::Snappy,
        Querious::IOFormat::Parquet::Compression::Zstd,
      ].each do |codec|
        uri = "mem://comp_#{codec}.parquet"
        opts = Querious::IOFormat::Parquet::WriterOptions.new(compression: codec, row_group_size: 256)
        session.write_parquet(session.sql("SELECT * FROM src_comp"), uri, opts).should eq(n.to_i64)

        pq = session.register_parquet("pq_#{codec}", uri)
        pq.metadata.num_rows.should eq(n.to_i64)
        pq.metadata.row_groups.size.should eq(2)
        pq.metadata.row_groups[0].columns[0].codec.should eq(codec)

        out = session.collect(session.sql("SELECT id, msg, score FROM pq_#{codec} ORDER BY id"))
        begin
          got_ids = [] of Int64
          got_msgs = [] of String?
          got_scores = [] of Float32?
          out.each do |b|
            got_ids.concat(b["id"].as(Querious::Columnar::Int64Array).to_a.map(&.not_nil!))
            got_msgs.concat(b["msg"].as(Querious::Columnar::Utf8ViewArray).to_a)
            got_scores.concat(b["score"].as(Querious::Columnar::Float32Array).to_a)
          end
          got_ids.should eq(ids)
          got_msgs.should eq(msgs)
          got_scores.should eq(scores)
        ensure
          out.each(&.release)
        end
      end

      src.release
    end
  end

  it "decodes external-style DictionaryPage (PLAIN_DICTIONARY / RLE_DICTIONARY) and DataPageV2 pages" do
    with_checked_pool do |pool|
      # Build a valid Parquet file containing:
      # col 0 ("svc"): DictionaryPage + DataPage (RLE_DICTIONARY, Snappy) with nulls
      # col 1 ("code"): DictionaryPage + DataPageV2 (PLAIN_DICTIONARY, Zstd) with nulls
      # col 2 ("val"): DataPageV2 (PLAIN, Zstd) with nulls
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("svc", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("code", Querious::Columnar::DataType.int32, nullable: true),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: true),
      ])

      io = IO::Memory.new
      io.write(Querious::IOFormat::Parquet::MAGIC)

      # --- Column 0: svc (DictionaryPage + DataPage V1 RLE_DICTIONARY, Snappy) ---
      svc_dict_off = io.pos.to_i64
      dict_strings = ["api", "billing", "auth"]
      dict_raw = IO::Memory.new
      dict_strings.each do |s|
        dict_raw.write_bytes(s.bytesize.to_i32, IO::ByteFormat::LittleEndian)
        dict_raw.write(s.to_slice)
      end
      dict_comp = Querious::IOFormat::Parquet::SnappyCodec.compress(dict_raw.to_slice)
      d_hdr = Querious::IOFormat::Parquet::PageHeader.new(
        uncompressed_page_size: dict_raw.size.to_i32,
        compressed_page_size: dict_comp.size,
        num_values: dict_strings.size,
        page_type: Querious::IOFormat::Parquet::PageType::DictionaryPage,
        encoding: Querious::IOFormat::Parquet::Encoding::Plain,
      )
      d_hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(io))
      io.write(dict_comp)

      svc_data_off = io.pos.to_i64
      # Logical values: ["api", nil, "billing", "auth", "api", "billing"]
      svc_col_tmp = Querious::Columnar::Utf8ViewArray.from_nullable(["api", nil, "billing", "auth", "api", "billing"], pool: pool)
      p1_raw = IO::Memory.new
      Querious::IOFormat::Parquet::RleDefLevels.encode(svc_col_tmp, p1_raw)
      svc_col_tmp.release
      Querious::IOFormat::Parquet::RleDefLevels.encode_rle_hybrid_indices([0_u32, 1_u32, 2_u32, 0_u32, 1_u32], 2, p1_raw)
      p1_comp = Querious::IOFormat::Parquet::SnappyCodec.compress(p1_raw.to_slice)
      p1_hdr = Querious::IOFormat::Parquet::PageHeader.new(
        uncompressed_page_size: p1_raw.size.to_i32,
        compressed_page_size: p1_comp.size,
        num_values: 6,
        page_type: Querious::IOFormat::Parquet::PageType::DataPage,
        encoding: Querious::IOFormat::Parquet::Encoding::RleDictionary,
      )
      p1_hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(io))
      io.write(p1_comp)

      col0_meta = Querious::IOFormat::Parquet::ColumnChunkMeta.new(
        physical_type: Querious::IOFormat::Parquet::PhysicalType::ByteArray,
        encodings: [Querious::IOFormat::Parquet::Encoding::RleDictionary, Querious::IOFormat::Parquet::Encoding::Plain],
        path_in_schema: ["svc"],
        codec: Querious::IOFormat::Parquet::Compression::Snappy,
        num_values: 6_i64,
        total_uncompressed_size: (dict_raw.size + p1_raw.size).to_i64,
        total_compressed_size: (dict_comp.size + p1_comp.size).to_i64,
        data_page_offset: svc_data_off,
        dictionary_page_offset: svc_dict_off,
      )

      # --- Column 1: code (DictionaryPage + DataPageV2 PLAIN_DICTIONARY, Zstd) ---
      code_dict_off = io.pos.to_i64
      cdict_raw = IO::Memory.new
      [200, 404, 500].each { |v| cdict_raw.write_bytes(v.to_i32, IO::ByteFormat::LittleEndian) }
      cdict_comp = Querious::IOFormat::Parquet::ZstdCodec.compress(cdict_raw.to_slice)
      cd_hdr = Querious::IOFormat::Parquet::PageHeader.new(
        uncompressed_page_size: cdict_raw.size.to_i32,
        compressed_page_size: cdict_comp.size,
        num_values: 3,
        page_type: Querious::IOFormat::Parquet::PageType::DictionaryPage,
        encoding: Querious::IOFormat::Parquet::Encoding::Plain,
      )
      cd_hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(io))
      io.write(cdict_comp)

      code_data_off = io.pos.to_i64
      # Logical values: [200, 500, nil, 404, 200, 200]
      code_tmp = Querious::Columnar::Int32Array.from_nullable([200, 500, nil, 404, 200, 200], pool: pool)
      def_prefixed = IO::Memory.new
      Querious::IOFormat::Parquet::RleDefLevels.encode(code_tmp, def_prefixed)
      code_tmp.release
      def_raw_v2 = def_prefixed.to_slice[4..] # DataPageV2 stores raw def levels without 4-byte prefix!

      idx_raw = IO::Memory.new
      Querious::IOFormat::Parquet::RleDefLevels.encode_rle_hybrid_indices([0_u32, 2_u32, 1_u32, 0_u32, 0_u32], 2, idx_raw)
      idx_comp = Querious::IOFormat::Parquet::ZstdCodec.compress(idx_raw.to_slice)

      p2_hdr = Querious::IOFormat::Parquet::PageHeader.new(
        uncompressed_page_size: def_raw_v2.size + idx_raw.size.to_i32,
        compressed_page_size: def_raw_v2.size + idx_comp.size,
        num_values: 6,
        page_type: Querious::IOFormat::Parquet::PageType::DataPageV2,
        encoding: Querious::IOFormat::Parquet::Encoding::PlainDictionary,
        num_nulls: 1,
        num_rows: 6,
        definition_levels_byte_length: def_raw_v2.size,
        repetition_levels_byte_length: 0,
        is_compressed: true,
      )
      p2_hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(io))
      io.write(def_raw_v2)
      io.write(idx_comp)

      col1_meta = Querious::IOFormat::Parquet::ColumnChunkMeta.new(
        physical_type: Querious::IOFormat::Parquet::PhysicalType::Int32,
        encodings: [Querious::IOFormat::Parquet::Encoding::PlainDictionary, Querious::IOFormat::Parquet::Encoding::Plain],
        path_in_schema: ["code"],
        codec: Querious::IOFormat::Parquet::Compression::Zstd,
        num_values: 6_i64,
        total_uncompressed_size: (cdict_raw.size + def_raw_v2.size + idx_raw.size).to_i64,
        total_compressed_size: (cdict_comp.size + def_raw_v2.size + idx_comp.size).to_i64,
        data_page_offset: code_data_off,
        dictionary_page_offset: code_dict_off,
      )

      # --- Column 2: val (DataPageV2 PLAIN, uncompressed flag = false) ---
      val_data_off = io.pos.to_i64
      val_tmp = Querious::Columnar::Int64Array.from_nullable([10_i64, 20_i64, 30_i64, nil, 50_i64, 60_i64], pool: pool)
      vdef_pref = IO::Memory.new
      Querious::IOFormat::Parquet::RleDefLevels.encode(val_tmp, vdef_pref)
      val_tmp.release
      vdef_raw = vdef_pref.to_slice[4..]

      vplain = IO::Memory.new
      [10_i64, 20_i64, 30_i64, 50_i64, 60_i64].each { |v| vplain.write_bytes(v, IO::ByteFormat::LittleEndian) }
      p3_hdr = Querious::IOFormat::Parquet::PageHeader.new(
        uncompressed_page_size: vdef_raw.size + vplain.size.to_i32,
        compressed_page_size: vdef_raw.size + vplain.size.to_i32,
        num_values: 6,
        page_type: Querious::IOFormat::Parquet::PageType::DataPageV2,
        encoding: Querious::IOFormat::Parquet::Encoding::Plain,
        num_nulls: 1,
        num_rows: 6,
        definition_levels_byte_length: vdef_raw.size,
        repetition_levels_byte_length: 0,
        is_compressed: false,
      )
      p3_hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(io))
      io.write(vdef_raw)
      io.write(vplain.to_slice)

      col2_meta = Querious::IOFormat::Parquet::ColumnChunkMeta.new(
        physical_type: Querious::IOFormat::Parquet::PhysicalType::Int64,
        encodings: [Querious::IOFormat::Parquet::Encoding::Plain],
        path_in_schema: ["val"],
        codec: Querious::IOFormat::Parquet::Compression::Zstd,
        num_values: 6_i64,
        total_uncompressed_size: (vdef_raw.size + vplain.size).to_i64,
        total_compressed_size: (vdef_raw.size + vplain.size).to_i64,
        data_page_offset: val_data_off,
      )

      # Footer
      schema_elems = [Querious::IOFormat::Parquet::SchemaElement.new("schema", num_children: 3)]
      schema.fields.each { |f| schema_elems << Querious::IOFormat::Parquet::SchemaElement.from_querious_field(f) }
      rg = Querious::IOFormat::Parquet::RowGroupMeta.new([col0_meta, col1_meta, col2_meta], 100_i64, 6_i64)
      fmeta = Querious::IOFormat::Parquet::FileMetaData.new(schema_elems, 6_i64, [rg])
      footer_io = IO::Memory.new
      fmeta.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(footer_io))
      io.write(footer_io.to_slice)
      io.write_bytes(footer_io.size.to_i32, IO::ByteFormat::LittleEndian)
      io.write(Querious::IOFormat::Parquet::MAGIC)

      store = Querious::IOStore::MemoryObjectStore.new
      store.put("external_v2_dict.parquet", io.to_slice)

      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.object_stores.register("ext", store)
      session.register_parquet("ext_tbl", "ext://external_v2_dict.parquet")

      out = session.collect(session.sql("SELECT svc, code, val FROM ext_tbl"))
      begin
        out.size.should eq(1)
        out[0]["svc"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["api", nil, "billing", "auth", "api", "billing"])
        out[0]["code"].as(Querious::Columnar::Int32Array).to_a.should eq([200, 500, nil, 404, 200, 200])
        out[0]["val"].as(Querious::Columnar::Int64Array).to_a.should eq([10_i64, 20_i64, 30_i64, nil, 50_i64, 60_i64])
      ensure
        out.each(&.release)
      end
    end
  end

  it "prunes row groups for reversed Literal op Column, UInt64, Float32, Int8/Int16, and Boolean comparisons" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("u64", Querious::Columnar::DataType.uint64, nullable: false),
        Querious::Columnar::Field.new("f32", Querious::Columnar::DataType.float32, nullable: false),
        Querious::Columnar::Field.new("i8", Querious::Columnar::DataType.int8, nullable: false),
        Querious::Columnar::Field.new("i16", Querious::Columnar::DataType.int16, nullable: false),
        Querious::Columnar::Field.new("flag", Querious::Columnar::DataType.boolean, nullable: false),
      ])

      b1 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::UInt64Array.from_values([10_u64, 20_u64], pool: pool),
        Querious::Columnar::Float32Array.from_values([1.0_f32, 2.0_f32], pool: pool),
        Querious::Columnar::Int8Array.from_values([-10_i8, -5_i8], pool: pool),
        Querious::Columnar::Int16Array.from_values([100_i16, 200_i16], pool: pool),
        Querious::Columnar::BooleanArray.from_values([false, false], pool: pool),
      ] of Querious::Columnar::ColumnArray)
      b2 = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::UInt64Array.from_values([1000_u64, 2000_u64], pool: pool),
        Querious::Columnar::Float32Array.from_values([50.0_f32, 60.0_f32], pool: pool),
        Querious::Columnar::Int8Array.from_values([20_i8, 30_i8], pool: pool),
        Querious::Columnar::Int16Array.from_values([5000_i16, 6000_i16], pool: pool),
        Querious::Columnar::BooleanArray.from_values([true, true], pool: pool),
      ] of Querious::Columnar::ColumnArray)

      src = session.register_batches("typed_src", schema, [b1, b2])
      session.write_parquet(
        session.sql("SELECT * FROM typed_src"),
        "mem://typed_prune.parquet",
        Querious::IOFormat::Parquet::WriterOptions.new(row_group_size: 2),
      )
      pq = session.register_parquet("typed_pq", "mem://typed_prune.parquet")
      pq.metadata.row_groups.size.should eq(2)

      rg0 = pq.metadata.row_groups[0]
      rg1 = pq.metadata.row_groups[1]

      # Reversed Literal op Column: 500 < u64 => u64 > 500 prunes rg0
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Querious.lit(500_u64) < Querious.col("u64")]).should be_true
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.lit(500_u64) < Querious.col("u64")]).should be_false

      # Float32 pruning
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Querious.col("f32") >= 10.0_f32]).should be_true
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.col("f32") >= 10.0_f32]).should be_false

      # Int8 pruning (including reversed literal)
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Querious.col("i8") > 0_i32]).should be_true
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.lit(0_i32) > Querious.col("i8")]).should be_true

      # Int16 pruning
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Querious.col("i16") >= 1000_i32]).should be_true
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.col("i16") < 1000_i32]).should be_true

      # Boolean pruning
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg0, schema, [Querious.col("flag").eq(true)]).should be_true
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.col("flag").eq(true)]).should be_false
      Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg1, schema, [Querious.lit(false).eq(Querious.col("flag"))]).should be_true

      # End-to-end SQL with reversed literal
      q = session.sql("SELECT u64 FROM typed_pq WHERE 500 < u64")
      phys = session.create_physical_plan(q)
      phys.explain.should contain("row_groups=1/2")
      phys.explain.should contain("pruned=1")
      out = session.collect(q)
      out[0]["u64"].as(Querious::Columnar::UInt64Array).to_a.should eq([1000_u64, 2000_u64])
      out.each(&.release)

      src.release
    end
  end

  it "reads Parquet footers and selected row-group column chunks via RangeReadIO without full object get()" do
    with_checked_pool do |pool|
      inner = Querious::IOStore::MemoryObjectStore.new
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("blob", Querious::Columnar::DataType.utf8_view, nullable: false),
      ])

      batches = (0...4).map do |rg_idx|
        base = rg_idx.to_i64 * 1000_i64
        ids = Array(Int64).new(500) { |i| base + i.to_i64 }
        blobs = Array(String).new(500) { |i| "unprojected-row-group-#{rg_idx}-row-#{i}-#{"z" * 120}" }
        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Int64Array.from_values(ids, pool: pool),
          Querious::Columnar::Utf8ViewArray.from_values(blobs, pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      writer_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      writer_session.object_stores.register("raw", inner)
      src = writer_session.register_batches("src_rg", schema, batches)
      writer_session.write_parquet(
        writer_session.sql("SELECT * FROM src_rg"),
        "raw://remote.parquet",
        Querious::IOFormat::Parquet::WriterOptions.new(compression: Querious::IOFormat::Parquet::Compression::Uncompressed, row_group_size: 500),
      )
      src.release

      range_store = RangeOnlyParquetStore.new(inner)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.object_stores.register("s3pq", range_store)

      pq = session.register_parquet("remote_pq", "s3pq://remote.parquet")
      pq.metadata.row_groups.size.should eq(4)
      range_store.full_get_calls.should eq(0)

      total_size = inner.head_size("remote.parquet")
      # Select only row group 3 and project only `id`
      q = session.sql("SELECT COUNT(id) AS cnt, MAX(id) AS mx FROM remote_pq WHERE id >= 3000")
      out = session.collect(q)
      begin
        out[0]["cnt"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(500_i64)
        out[0]["mx"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(3499_i64)
      ensure
        out.each(&.release)
      end

      range_store.full_get_calls.should eq(0)
      range_store.range_get_calls.should be > 0
      range_store.range_bytes_read.should be < (total_size // 2)
    end
  end

  it "supports multi-partition parallel ParquetScanExec, scan_bytes_limit enforcement, and CachingObjectStore metadata reads" do
    with_checked_pool do |pool|
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("grp", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("val", Querious::Columnar::DataType.int64, nullable: false),
      ])

      batches = (0...8).map do |rg_idx|
        grps = Array(String).new(10) { |i| "k#{i % 4}" }
        vals = Array(Int64).new(10) { |i| (rg_idx * 10 + i + 1).to_i64 }
        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Utf8ViewArray.from_values(grps, pool: pool),
          Querious::Columnar::Int64Array.from_values(vals, pool: pool),
        ] of Querious::Columnar::ColumnArray)
      end

      backing = Querious::IOStore::MemoryObjectStore.new
      w_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      w_session.object_stores.register("memraw", backing)
      src = w_session.register_batches("src_pq_par", schema, batches)
      w_session.write_parquet(
        w_session.sql("SELECT * FROM src_pq_par"),
        "memraw://multi_rg.parquet",
        Querious::IOFormat::Parquet::WriterOptions.new(row_group_size: 10),
      )
      src.release

      # CachingObjectStore metadata reads + read_metadata_if_exists
      cached_store = Querious::IOStore::CachingObjectStore.new(backing, block_size: 4096)
      meta1 = Querious::IOFormat::Parquet::Reader.read_metadata(cached_store, "multi_rg.parquet")
      meta1.row_groups.size.should eq(8)
      misses_after_first = cached_store.cache_misses

      meta2 = Querious::IOFormat::Parquet::Reader.read_metadata(cached_store, "multi_rg.parquet")
      meta2.row_groups.size.should eq(8)
      cached_store.cache_misses.should eq(misses_after_first)
      cached_store.cache_hits.should be > 0_i64

      Querious::IOFormat::Parquet::Reader.read_metadata_if_exists(cached_store, "does_not_exist.parquet").should be_nil
      Querious::IOFormat::Parquet::Reader.read_metadata_if_exists(cached_store, "multi_rg.parquet").should_not be_nil

      # Multi-partition sharding via output_partitioning & with_target_partitions
      pq_tbl = Querious::IOFormat::Parquet::ParquetTable.new(cached_store, "multi_rg.parquet", metadata: meta1)
      base_exec = pq_tbl.scan(nil, [] of Querious::LogicalExpr, nil).as(Querious::IOFormat::Parquet::ParquetScanExec)
      base_exec.output_partitioning.partition_count.should eq(1)

      part_exec = base_exec.with_target_partitions(4).as(Querious::IOFormat::Parquet::ParquetScanExec)
      part_exec.output_partitioning.partition_count.should eq(4)
      part_exec.explain.should contain("partitions=4")

      ctx = Querious::TaskContext.new(Querious::RuntimeEnv.new(memory_pool: pool))
      total_rows = 0_i64
      total_sum = 0_i64
      4.times do |p|
        out = part_exec.execute(p, ctx).collect_batches
        out.each do |b|
          total_rows += b.row_count.to_i64
          arr = b["val"].as(Querious::Columnar::Int64Array)
          b.row_count.times { |i| total_sum += arr.raw_value(i) }
          b.release
        end
      end
      total_rows.should eq(80_i64)
      total_sum.should eq((1..80).sum.to_i64)
      ctx.scanned_bytes.should be > 0_i64

      # End-to-end parallel SQL GROUP BY with target_partitions=4
      par_env = Querious::RuntimeEnv.default_parallel(memory_pool: pool, target_partitions: 4)
      par_session = Querious::Session.new(par_env)
      par_session.register_table("pq_par", pq_tbl)
      q = par_session.sql("SELECT grp, SUM(val) AS s, COUNT(*) AS c FROM pq_par GROUP BY grp ORDER BY grp")
      phys = par_session.create_physical_plan(q)
      phys.explain.should contain("partitions=4")
      res = par_session.collect(q)
      begin
        sum_all = 0_i64
        cnt_all = 0_i64
        res.each do |b|
          s_col = b["s"].as(Querious::Columnar::Int64Array)
          c_col = b["c"].as(Querious::Columnar::Int64Array)
          b.row_count.times do |i|
            sum_all += s_col.raw_value(i)
            cnt_all += c_col.raw_value(i)
          end
        end
        cnt_all.should eq(80_i64)
        sum_all.should eq((1..80).sum.to_i64)
      ensure
        res.each(&.release)
      end

      # Scan-byte budget enforcement raises ScanLimitError with zero leaks
      tight_session = Querious::Session.new(
        Querious::RuntimeEnv.new(memory_pool: pool),
        config: Querious::SessionConfig.new(scan_bytes_limit: 64_i64),
      )
      tight_session.register_table("pq_tight", pq_tbl)
      expect_raises(Querious::ScanLimitError) do
        tight_session.collect(tight_session.sql("SELECT grp, val FROM pq_tight"))
      end
    end
  end

  it "uses official parquet.thrift ConvertedType enum values for unsigned and signed integers" do
    Querious::IOFormat::Parquet::ConvertedType::Utf8.value.should eq(0)
    Querious::IOFormat::Parquet::ConvertedType::Date.value.should eq(6)
    Querious::IOFormat::Parquet::ConvertedType::TimestampMillis.value.should eq(9)
    Querious::IOFormat::Parquet::ConvertedType::TimestampMicros.value.should eq(10)
    Querious::IOFormat::Parquet::ConvertedType::UInt8.value.should eq(11)
    Querious::IOFormat::Parquet::ConvertedType::UInt16.value.should eq(12)
    Querious::IOFormat::Parquet::ConvertedType::UInt32.value.should eq(13)
    Querious::IOFormat::Parquet::ConvertedType::UInt64.value.should eq(14)
    Querious::IOFormat::Parquet::ConvertedType::Int8.value.should eq(15)
    Querious::IOFormat::Parquet::ConvertedType::Int16.value.should eq(16)
    Querious::IOFormat::Parquet::ConvertedType::Int32.value.should eq(17)
    Querious::IOFormat::Parquet::ConvertedType::Int64.value.should eq(18)
  end

  it "roundtrips BinaryView, Dictionary encoding (including single-entry bit_width=0), DataPageV2, and emits column_orders" do
    with_checked_pool do |pool|
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("u64", Querious::Columnar::DataType.uint64, nullable: true),
        Querious::Columnar::Field.new("str", Querious::Columnar::DataType.utf8_view, nullable: true),
        Querious::Columnar::Field.new("bin", Querious::Columnar::DataType.binary_view, nullable: true),
        Querious::Columnar::Field.new("only_one", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      bv_builder = Querious::Columnar::Utf8ViewArrayBuilder.new(4, pool: pool)
      bv_builder.append_bytes(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
      bv_builder.append_null
      bv_builder.append_bytes(Bytes[0xDE_u8, 0xAD_u8, 0xBE_u8, 0xEF_u8])
      bv_builder.append_bytes(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
      bv_utf8 = bv_builder.finish
      bin_col = Querious::SchemaEvolution::BinaryViewNullArray.new(
        bv_utf8.views.retain,
        bv_utf8.data_buffers.map(&.retain),
        bv_utf8.length,
        bv_utf8.validity.try(&.retain),
      )
      bv_utf8.release

      batch = Querious::Columnar::RecordBatch.new(schema, [
        Querious::Columnar::UInt64Array.from_nullable([0_u64, 18_000_000_000_000_000_000_u64, nil, 42_u64], pool: pool).as(Querious::Columnar::ColumnArray),
        Querious::Columnar::Utf8ViewArray.from_nullable(["alpha", nil, "alpha", "beta"], pool: pool).as(Querious::Columnar::ColumnArray),
        bin_col.as(Querious::Columnar::ColumnArray),
        Querious::Columnar::Utf8ViewArray.from_nullable(["singleton", nil, "singleton", nil], pool: pool).as(Querious::Columnar::ColumnArray),
      ])

      src = session.register_batches("src_dict_v2", schema, [batch])
      begin
        # Verify RLE hybrid indices for bit_width == 0 still emit the RLE run header varint
        rle_io = IO::Memory.new
        Querious::IOFormat::Parquet::RleDefLevels.encode_rle_hybrid_indices([0_u32, 0_u32], 0, rle_io)
        rle_io.to_slice.should eq(Bytes[0_u8, 4_u8]) # bit_width=0, run_len=2 << 1 = 4, 0 value bytes

        [
          {Querious::IOFormat::Parquet::Compression::Uncompressed, true, 1},
          {Querious::IOFormat::Parquet::Compression::Snappy, true, 2},
          {Querious::IOFormat::Parquet::Compression::Zstd, false, 2},
          {Querious::IOFormat::Parquet::Compression::Zstd, true, 2},
        ].each_with_index do |(codec, use_dict, page_ver), idx|
          uri = "mem://dict_v2_#{idx}.parquet"
          opts = Querious::IOFormat::Parquet::WriterOptions.new(
            compression: codec,
            row_group_size: 4,
            use_dictionary: use_dict,
            data_page_version: page_ver,
          )
          session.write_parquet(session.sql("SELECT * FROM src_dict_v2"), uri, opts).should eq(4_i64)

          # Verify FileMetaData.column_orders (field 7) is present in the Thrift footer
          store, path = session.object_stores.resolve(uri)
          raw = store.get(path)
          footer_len = IO::ByteFormat::LittleEndian.decode(Int32, raw[raw.size - 8, 4])
          footer_bytes = raw[raw.size - 8 - footer_len, footer_len]
          has_column_orders = false
          tr = Querious::IOFormat::Parquet::ThriftCompact::Reader.new(IO::Memory.new(footer_bytes, writable: false))
          tr.read_struct do |fid, wt|
            if fid == 7
              _, sz = tr.read_list_header
              sz.should eq(4)
              sz.times { tr.skip(Querious::IOFormat::Parquet::ThriftCompact::STRUCT) }
              has_column_orders = true
            else
              tr.skip(wt)
            end
          end
          has_column_orders.should be_true

          pq_tbl = session.register_parquet("pq_dict_v2_#{idx}", uri)
          pq_tbl.schema[0].data_type.should eq(Querious::Columnar::DataType.uint64)
          pq_tbl.schema[1].data_type.should eq(Querious::Columnar::DataType.utf8_view)
          pq_tbl.schema[2].data_type.should eq(Querious::Columnar::DataType.binary_view)
          pq_tbl.schema[3].data_type.should eq(Querious::Columnar::DataType.utf8_view)

          if use_dict
            pq_tbl.metadata.row_groups[0].columns[0].dictionary_page_offset.should_not be_nil
            pq_tbl.metadata.row_groups[0].columns[2].dictionary_page_offset.should_not be_nil
          end

          out = session.collect(session.sql("SELECT * FROM pq_dict_v2_#{idx}"))
          begin
            out.size.should eq(1)
            b = out[0]
            b["u64"].as(Querious::Columnar::UInt64Array).to_a.should eq([0_u64, 18_000_000_000_000_000_000_u64, nil, 42_u64])
            b["str"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["alpha", nil, "alpha", "beta"])
            dec_bin = b["bin"].as(Querious::SchemaEvolution::BinaryViewNullArray)
            dec_bin.raw_bytes(0).should eq(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
            dec_bin.null?(1).should be_true
            dec_bin.raw_bytes(2).should eq(Bytes[0xDE_u8, 0xAD_u8, 0xBE_u8, 0xEF_u8])
            dec_bin.raw_bytes(3).should eq(Bytes[0x00_u8, 0xFF_u8, 0xFE_u8])
            b["only_one"].as(Querious::Columnar::Utf8ViewArray).to_a.should eq(["singleton", nil, "singleton", nil])
          ensure
            out.each(&.release)
          end
        end
      ensure
        src.release
      end
    end
  end

  it "decodes Parquet v2 LogicalType annotations (STRING, DATE, TIMESTAMP, INTEGER) without legacy ConvertedType" do
    # Build a SchemaElement with PhysicalType::ByteArray and LogicalType::STRING (field 10 -> field 1)
    str_io = IO::Memory.new
    w = Querious::IOFormat::Parquet::ThriftCompact::Writer.new(str_io)
    w.write_struct_begin
    w.write_i32_field(1_i16, Querious::IOFormat::Parquet::PhysicalType::ByteArray.value)
    w.write_i32_field(3_i16, Querious::IOFormat::Parquet::Repetition::Optional.value)
    w.write_string_field(4_i16, "v2_str")
    w.write_struct_field_begin(10_i16) # LogicalType
    w.write_struct_field_begin(1_i16)  # StringType {}
    w.write_struct_end
    w.write_struct_end
    w.write_struct_end
    se_str = Querious::IOFormat::Parquet::SchemaElement.read_thrift(
      Querious::IOFormat::Parquet::ThriftCompact::Reader.new(IO::Memory.new(str_io.to_slice, writable: false))
    )
    se_str.to_querious_field.data_type.should eq(Querious::Columnar::DataType.utf8_view)

    # Unannotated PhysicalType::ByteArray MUST decode to BinaryView
    bin_io = IO::Memory.new
    bw = Querious::IOFormat::Parquet::ThriftCompact::Writer.new(bin_io)
    bw.write_struct_begin
    bw.write_i32_field(1_i16, Querious::IOFormat::Parquet::PhysicalType::ByteArray.value)
    bw.write_i32_field(3_i16, Querious::IOFormat::Parquet::Repetition::Optional.value)
    bw.write_string_field(4_i16, "raw_bin")
    bw.write_struct_end
    se_bin = Querious::IOFormat::Parquet::SchemaElement.read_thrift(
      Querious::IOFormat::Parquet::ThriftCompact::Reader.new(IO::Memory.new(bin_io.to_slice, writable: false))
    )
    se_bin.to_querious_field.data_type.should eq(Querious::Columnar::DataType.binary_view)
  end

  it "encodes and decodes Apache Parquet spec-compliant BloomFilterHeader and ColumnMetaData fields 14 & 15" do
    hdr_io = IO::Memory.new
    hdr = Querious::IOFormat::Parquet::BloomFilterHeader.new(32)
    hdr.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(hdr_io))
    wire = hdr_io.to_slice

    # Exact Thrift Compact wire bytes per parquet.thrift BloomFilterHeader:
    # field 1 (i32 = 32 -> zigzag 64 = 0x40): 0x15 0x40
    # field 2 (union -> field 1 SplitBlockAlgorithm {}): 0x1C 0x1C 0x00 0x00
    # field 3 (union -> field 1 XxHash {}):              0x1C 0x1C 0x00 0x00
    # field 4 (union -> field 1 Uncompressed {}):        0x1C 0x1C 0x00 0x00
    # stop:                                              0x00
    expected = Bytes[
      0x15_u8, 0x40_u8,
      0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
      0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
      0x1C_u8, 0x1C_u8, 0x00_u8, 0x00_u8,
      0x00_u8,
    ]
    wire.should eq(expected)

    decoded = Querious::IOFormat::Parquet::BloomFilterHeader.read_thrift(
      Querious::IOFormat::Parquet::ThriftCompact::Reader.new(IO::Memory.new(wire, writable: false))
    )
    decoded.num_bytes.should eq(32)
    decoded.algorithm.should eq(Querious::IOFormat::Parquet::BloomFilterAlgorithm::SplitBlock)
    decoded.hash.should eq(Querious::IOFormat::Parquet::BloomFilterHash::XxHash)
    decoded.compression.should eq(Querious::IOFormat::Parquet::BloomFilterCompression::Uncompressed)
    decoded.supported?.should be_true

    # Round-trip ColumnChunkMeta fields 14 (bloom_filter_offset) and 15 (bloom_filter_length)
    col_io = IO::Memory.new
    cm = Querious::IOFormat::Parquet::ColumnChunkMeta.new(
      physical_type: Querious::IOFormat::Parquet::PhysicalType::ByteArray,
      encodings: [Querious::IOFormat::Parquet::Encoding::Plain],
      path_in_schema: ["trace_id"],
      codec: Querious::IOFormat::Parquet::Compression::Snappy,
      num_values: 100_i64,
      total_uncompressed_size: 4096_i64,
      total_compressed_size: 2048_i64,
      data_page_offset: 4_i64,
      bloom_filter_offset: 2052_i64,
      bloom_filter_length: 1039,
    )
    cm.write_thrift(Querious::IOFormat::Parquet::ThriftCompact::Writer.new(col_io))
    cm2 = Querious::IOFormat::Parquet::ColumnChunkMeta.read_thrift(
      Querious::IOFormat::Parquet::ThriftCompact::Reader.new(IO::Memory.new(col_io.to_slice, writable: false))
    )
    cm2.bloom_filter_offset.should eq(2052_i64)
    cm2.bloom_filter_length.should eq(1039)
  end

  it "prunes 4 of 5 overlapping-min/max row groups via Parquet Split-Block Bloom Filters for = and IN predicates with caching" do
    with_checked_pool do |pool|
      inner = Querious::IOStore::MemoryObjectStore.new
      schema = Querious::Columnar::Schema.new([
        Querious::Columnar::Field.new("trace_id", Querious::Columnar::DataType.utf8_view, nullable: false),
        Querious::Columnar::Field.new("span_id", Querious::Columnar::DataType.int64, nullable: false),
        Querious::Columnar::Field.new("payload", Querious::Columnar::DataType.utf8_view, nullable: true),
      ])

      rg_count = 5
      rg_rows = 200
      batches = Array(Querious::Columnar::RecordBatch).new(rg_count) do |g|
        trace_ids = Array(String).new(rg_rows) do |i|
          if i == 0
            # Anchor min across every row group to force 100% overlapping min/max stats
            "00000000-0000-0000-0000-000000000000"
          elsif i == rg_rows - 1
            # Anchor max across every row group to force 100% overlapping min/max stats
            "ffffffff-ffff-ffff-ffff-ffffffffffff"
          else
            # High-cardinality UUID unique to row group `g`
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

        Querious::Columnar::RecordBatch.new(schema, [
          Querious::Columnar::Utf8ViewArray.from_values(trace_ids, pool: pool).as(Querious::Columnar::ColumnArray),
          Querious::Columnar::Int64Array.from_values(span_ids, pool: pool).as(Querious::Columnar::ColumnArray),
          Querious::Columnar::Utf8ViewArray.from_nullable(payloads, pool: pool).as(Querious::Columnar::ColumnArray),
        ])
      end

      w_session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      w_session.object_stores.register("raw", inner)
      src = w_session.register_batches("src_traces", schema, batches)
      opts = Querious::IOFormat::Parquet::WriterOptions.new(
        compression: Querious::IOFormat::Parquet::Compression::Snappy,
        row_group_size: rg_rows,
        bloom_filter_columns: ["trace_id", "span_id"],
        bloom_filter_fpp: 0.001,
      )
      w_session.write_parquet(w_session.sql("SELECT * FROM src_traces"), "raw://traces_bloom.parquet", opts).should eq((rg_count * rg_rows).to_i64)
      src.release

      range_store = RangeOnlyParquetStore.new(inner)
      session = Querious::Session.new(Querious::RuntimeEnv.new(memory_pool: pool))
      session.object_stores.register("s3bf", range_store)

      pq = session.register_parquet("traces", "s3bf://traces_bloom.parquet")
      pq.metadata.row_groups.size.should eq(5)
      pq.metadata.row_groups.each do |rg|
        rg.columns[0].bloom_filter_offset.should_not be_nil
        rg.columns[0].bloom_filter_length.should_not be_nil
        rg.columns[1].bloom_filter_offset.should_not be_nil
        rg.columns[1].bloom_filter_length.should_not be_nil
        rg.columns[2].bloom_filter_offset.should be_nil
        rg.columns[2].bloom_filter_length.should be_nil
      end

      # Target UUID lives strictly in row group 3; min/max ranges overlap 100% across all 5 row groups
      target_rg3 = "00000003-002a-4000-8000-#{(3 * 100_000 + 42).to_s(16).rjust(12, '0')}"
      eq_filter = Querious.col("trace_id").eq(target_rg3)
      pq.metadata.row_groups.each do |rg|
        Querious::IOFormat::Parquet::RowGroupPruner.can_prune?(rg, pq.schema, [eq_filter]).should be_false
      end

      # 1. Equality (=) predicate: Bloom filter prunes 4 of 5 row groups!
      q1 = session.sql("SELECT trace_id, span_id FROM traces WHERE trace_id = '#{target_rg3}'")
      phys1 = session.create_physical_plan(q1)
      exp1 = phys1.explain
      exp1.should contain("row_groups=1/5")
      exp1.should contain("pruned=4")
      exp1.should contain("bloom_pruned=4")

      out1 = session.collect(q1)
      begin
        rows1 = out1.sum(&.row_count)
        rows1.should eq(1)
        out1[0]["trace_id"].as(Querious::Columnar::Utf8ViewArray)[0].should eq(target_rg3)
        out1[0]["span_id"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(40_042_i64)
      ensure
        out1.each(&.release)
      end
      range_store.full_get_calls.should eq(0)
      misses_after_q1 = pq.bloom_cache.misses
      misses_after_q1.should eq(5_i64)

      # 2. Second query on `trace_id` hits in-memory BloomFilterCache with zero additional Bloom I/O
      target_rg1 = "00000001-0007-4000-8000-#{(1 * 100_000 + 7).to_s(16).rjust(12, '0')}"
      target_rg4 = "00000004-0063-4000-8000-#{(4 * 100_000 + 99).to_s(16).rjust(12, '0')}"
      q2 = session.sql("SELECT trace_id, span_id FROM traces WHERE trace_id IN ('#{target_rg1}', '#{target_rg4}') ORDER BY span_id")
      phys2 = session.create_physical_plan(q2)
      exp2 = phys2.explain
      exp2.should contain("row_groups=2/5")
      exp2.should contain("pruned=3")
      exp2.should contain("bloom_pruned=3")
      pq.bloom_cache.misses.should eq(misses_after_q1)
      pq.bloom_cache.hits.should be >= 5_i64

      out2 = session.collect(q2)
      begin
        got_ids = [] of Int64
        out2.each do |b|
          col = b["span_id"].as(Querious::Columnar::Int64Array)
          b.row_count.times { |i| got_ids << col.raw_value(i) }
        end
        got_ids.should eq([20_007_i64, 50_099_i64])
      ensure
        out2.each(&.release)
      end

      # 3. IN (...) with absent values prunes all 5 of 5 row groups!
      q3 = session.sql("SELECT trace_id FROM traces WHERE trace_id IN ('99999999-0000-4000-8000-000000000001', '99999999-0000-4000-8000-000000000002')")
      phys3 = session.create_physical_plan(q3)
      phys3.explain.should contain("row_groups=0/5")
      phys3.explain.should contain("bloom_pruned=5")
      out3 = session.collect(q3)
      begin
        out3.sum(&.row_count).should eq(0)
      ensure
        out3.each(&.release)
      end

      # 4. Equality (=) on Int64 `span_id` prunes 4 of 5 row groups via SBBF!
      q4 = session.sql("SELECT span_id FROM traces WHERE span_id = 30015")
      phys4 = session.create_physical_plan(q4)
      phys4.explain.should contain("row_groups=1/5")
      phys4.explain.should contain("bloom_pruned=4")
      out4 = session.collect(q4)
      begin
        out4.sum(&.row_count).should eq(1)
        out4[0]["span_id"].as(Querious::Columnar::Int64Array).raw_value(0).should eq(30_015_i64)
      ensure
        out4.each(&.release)
      end
      range_store.full_get_calls.should eq(0)
    end
  end

  it "roundtrips pointer-based Snappy codec across edge cases (empty, tiny, offset=1 RLE, short overlap, long matches, random)" do
    codec = Querious::IOFormat::Parquet::SnappyCodec
    cases = [
      Bytes.empty,
      "a".to_slice,
      "hello!".to_slice,
      ("A" * 4096).to_slice,                                              # offset == 1 memset fast path
      ("ab" * 2048).to_slice,                                             # offset == 2 overlap copy
      ("abc" * 1500).to_slice,                                            # offset == 3 overlap copy
      ("abcd1234" * 1000).to_slice,                                       # offset == 8 8-byte unaligned loop
      ("the-quick-brown-fox-jumps-over-" * 200).to_slice,                 # offset > 16 long matches
      Bytes.new(8192) { |i| ((i.to_u32 &* 2654435761_u32) >> 24).to_u8 }, # high-entropy incompressible
    ]

    cases.each do |input|
      comp = codec.compress(input)
      codec.uncompressed_length(comp).should eq(input.size)
      codec.decompress(comp).should eq(input)

      # Also verify decompress_into
      if input.size > 0
        dst = Bytes.new(input.size)
        written = codec.decompress_into(comp, dst.to_unsafe, dst.size)
        written.should eq(input.size)
        dst.should eq(input)
      end
    end
  end
end

private class RangeOnlyParquetStore
  include Querious::IOStore::ObjectStore

  getter full_get_calls = 0
  getter range_get_calls = 0
  getter range_bytes_read = 0_i64

  def initialize(@inner : Querious::IOStore::MemoryObjectStore)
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
    Querious::IOStore::RangeReadIO.new(self, path, chunk_size: 4096)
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
