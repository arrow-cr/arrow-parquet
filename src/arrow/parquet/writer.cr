require "compress/gzip"
require "./crc32"
require "./column_reader"
require "./page_statistics"
require "./shredder"

module Arrow
  module Parquet
    # Configuration options for `Arrow::Parquet::Writer` and `Arrow::Parquet::Format`.
    #
    # Columns are named by their `SchemaNode#dotted_path`, which for those that are
    # not nested is just the name.
    #
    # ```
    # opts = Arrow::Parquet::WriterOptions.new(
    #   compression: Arrow::Parquet::Compression::Zstd,
    #   row_group_size: 65_536,
    #   use_dictionary: true,
    #   data_page_version: 2,
    #   bloom_filter_columns: ["trace_id"],
    #   bloom_filter_fpp: 0.01,
    #   column_encodings: {"time" => Arrow::Parquet::Encoding::DeltaBinaryPacked},
    #   key_value_metadata: {"source" => "sensors"},
    # )
    # ```
    struct WriterOptions
      # A column that the rows are sorted by.
      record SortColumn, path : String, descending : Bool = false, nulls_first : Bool = false

      # Compression codec applied to data and dictionary pages.
      getter compression : Compression
      # Maximum number of rows buffered per emitted Parquet row group.
      getter row_group_size : Int32
      # Whether to attempt dictionary encoding (`RLE_DICTIONARY`) for supported columns.
      getter? use_dictionary : Bool
      # Parquet data page format version (`1` for `DataPage`, `2` for `DataPageV2`).
      getter data_page_version : Int32
      # Column names for which Parquet Split-Block Bloom Filters should be written.
      getter bloom_filter_columns : Array(String)
      # Target false-positive probability for emitted Split-Block Bloom Filters.
      getter bloom_filter_fpp : Float64
      # Encodings to use for the values of some columns instead of `Encoding::Plain`.
      # These columns do not get dictionaries.
      getter column_encodings : Hash(String, Encoding)
      # Entries to add to the footer, next to the metadata of the schema.
      getter key_value_metadata : Hash(String, String)
      # Field IDs to write. Top level columns can also have one in the Arrow field
      # metadata, as `SchemaElement::FIELD_ID_KEY`.
      getter field_ids : Hash(String, Int32)
      # The order of the rows, which is only noted in the file, not established.
      getter sorting_columns : Array(SortColumn)
      # Uncompressed size in bytes at which a data page ends. Rows are never split.
      getter page_size : Int32
      # Number of rows at which a data page ends.
      getter page_rows : Int32
      # Whether to write the bounds and positions of all data pages, which lets
      # readers skip some of them.
      getter? write_page_index : Bool
      # Whether to write a checksum for each page.
      getter? write_page_checksums : Bool
      # Whether to store the Arrow schema in the footer, so that readers can restore
      # what Parquet has no type for, such as the names of time zones.
      getter? store_arrow_schema : Bool
      # Level for Zstandard.
      getter compression_level : Int32
      # Keys to encrypt the file with. See `FileEncryption`.
      getter encryption : Encryption?

      # Creates a `WriterOptions` configuration for Parquet writing.
      def initialize(
        @compression : Compression = Compression::Zstd,
        @row_group_size : Int32 = 65_536,
        @use_dictionary : Bool = false,
        @data_page_version : Int32 = 1,
        @bloom_filter_columns : Array(String) = [] of String,
        @bloom_filter_fpp : Float64 = 0.01,
        @column_encodings : Hash(String, Encoding) = {} of String => Encoding,
        @key_value_metadata : Hash(String, String) = {} of String => String,
        @field_ids : Hash(String, Int32) = {} of String => Int32,
        @sorting_columns : Array(SortColumn) = [] of SortColumn,
        @page_size : Int32 = 1024 * 1024,
        @page_rows : Int32 = 20_480,
        @write_page_index : Bool = true,
        @write_page_checksums : Bool = true,
        @store_arrow_schema : Bool = true,
        @compression_level : Int32 = 1,
        @encryption : Encryption? = nil,
      )
        raise ArgumentError.new("row_group_size must be positive, got #{@row_group_size}") if @row_group_size < 1
        raise ArgumentError.new("page_size must be positive, got #{@page_size}") if @page_size < 1
        raise ArgumentError.new("page_rows must be positive, got #{@page_rows}") if @page_rows < 1
      end
    end

    # Spec-compliant Apache Parquet 1.0/2.0 streaming writer for flat and nested
    # columns, with optional dictionary and other encodings, DataPage V1/V2, page
    # indexes, and Split-Block Bloom Filters.
    #
    # ```
    # opts = Arrow::Parquet::WriterOptions.new(
    #   compression: Arrow::Parquet::Compression::Zstd,
    #   use_dictionary: true,
    #   data_page_version: 2,
    # )
    # io = IO::Memory.new
    # rows = Arrow::Parquet::Writer.write_batches([batch], schema, io, pool: pool, options: opts)
    # ```
    #
    # To write batches as they come, use an instance:
    #
    # ```
    # meta = Arrow::Parquet::Writer.open(io, schema, pool, opts) do |writer|
    #   while batch = next_batch
    #     writer.write(batch)
    #     batch.release
    #   end
    # end
    # meta.num_rows
    # ```
    class Writer
      # :nodoc:
      private class Scratch
        MAX_POOLED_SCRATCH = 16
        MAX_RETAINED_BYTES = 4 * 1024 * 1024
        @@pool_mutex = Sync::Mutex.new
        @@pool = [] of Scratch

        # The page that is being put together.
        getter page_io = IO::Memory.new(65_536)
        # Its values, while they are not part of it yet.
        getter values_io = IO::Memory.new
        # Values that still have to be encoded.
        getter plain_io = IO::Memory.new
        # Its header.
        getter header_io = IO::Memory.new(128)

        @comp_buf : Bytes = Bytes.empty
        @snappy_ht : Slice(UInt16)?
        @zstd_cctx : ::LibZstd::CCtx?

        def self.acquire : Scratch
          @@pool_mutex.synchronize { @@pool.pop? } || new
        end

        # Above this size, Snappy gets its input in parts, as the largest possible size of
        # the result would not fit any more.
        SNAPPY_PART = 1 << 26

        def compress(raw : Bytes, options : WriterOptions) : Bytes
          case codec = options.compression
          when .uncompressed?
            raw
          when .snappy?
            table = @snappy_ht ||= Slice(UInt16).new(::Snappy::HASH_SIZE, 0_u16)
            return compress_parts(raw, table) if raw.size > SNAPPY_PART
            dst = buffer(::Snappy.max_compressed_length(raw.size))
            dst[0, ::Snappy.compress_into(raw, dst.to_unsafe, table)]
          when .gzip?
            io = IO::Memory.new
            Compress::Gzip::Writer.open(io, &.write(raw))
            io.to_slice
          when .zstd?
            # Zstd finds out by itself if the result does not fit.
            dst = buffer(Math.min(raw.size.to_i64 + (raw.size >> 8) + 128 * 1024, Int32::MAX.to_i64).to_i32)
            context = @zstd_cctx ||= ::Zstd.acquire_cctx
            dst[0, ::Zstd.compress_into_with_ctx(context, raw, dst, level: options.compression_level)]
          when .brotli?
            Brotli.compress(raw)
          when .lz4_raw?
            dst = buffer(Lz4.max_compressed_length(raw.size))
            dst[0, Lz4.compress(raw, dst)]
          when .lz4?
            dst = buffer(Lz4.max_compressed_length(raw.size) + 8)
            dst[0, Lz4.compress_hadoop(raw, dst)]
          else
            raise UnsupportedError.new("Parquet writer compression #{codec} is not supported")
          end
        rescue ex : ::Zstd::Error | ::Snappy::Error
          raise Error.new(ex.message)
        rescue ex : OverflowError | IO::EOFError
          raise UnsupportedError.new("A Parquet page of #{raw.size} bytes is too large to compress", cause: ex)
        end

        # A Snappy block is its size followed by elements that only refer to what is up to
        # 64 KiB before them. Those of several blocks thus also make up a single one.
        private def compress_parts(raw : Bytes, table : Slice(UInt16)) : Bytes
          io = IO::Memory.new((raw.size // 2).clamp(64, 1 << 30))
          size = raw.size.to_u32
          while size >= 0x80
            io.write_byte((size & 0x7f).to_u8 | 0x80_u8)
            size >>= 7
          end
          io.write_byte(size.to_u8)
          part = buffer(::Snappy.max_compressed_length(SNAPPY_PART))
          until raw.empty?
            source = raw[0, Math.min(raw.size, SNAPPY_PART)]
            written = ::Snappy.compress_into(source, part.to_unsafe, table)
            prefix = part.index! { |byte| byte < 0x80 } + 1
            io.write(part[prefix, written - prefix])
            raw += source.size
          end
          io.to_slice
        end

        private def buffer(size : Int32) : Bytes
          if @comp_buf.size < size
            @comp_buf = Bytes.new(Math.min(Math.max(size.to_i64, @comp_buf.size.to_i64 * 2), Int32::MAX.to_i64))
          end
          @comp_buf
        end

        def close : Nil
          @page_io = trim(@page_io)
          @values_io = trim(@values_io)
          @plain_io = trim(@plain_io)
          @header_io.clear
          @comp_buf = Bytes.empty if @comp_buf.size > MAX_RETAINED_BYTES

          kept = @@pool_mutex.synchronize do
            @@pool << self if @@pool.size < MAX_POOLED_SCRATCH
          end
          return if kept
          if context = @zstd_cctx
            @zstd_cctx = nil
            ::Zstd.release_cctx(context)
          end
        end

        private def trim(io : IO::Memory) : IO::Memory
          return IO::Memory.new if io.bytesize > MAX_RETAINED_BYTES
          io.clear
          io
        end
      end

      # The part of a column that goes into one page: a range of its entries, the
      # range of values they have, and the number of rows.
      private record Page, start : Int32, count : Int32, value_start : Int32, values : Int32, rows : Int32

      # Page indexes of a column chunk that are still to be written.
      private record PendingIndex, row_group : Int32, column : Int32, bounds : ColumnIndex?, pages : OffsetIndex

      # Writes a file to `io`, yielding the writer. Returns the metadata of the file.
      # `io` stays open.
      def self.open(
        io : IO,
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
        & : Writer ->
      ) : FileMetaData
        writer = new(io, schema, pool, options)
        begin
          yield writer
          writer.close
        ensure
          writer.abort
        end
      end

      # Streams batches from `stream` into a Parquet file written to `io`,
      # releasing each consumed batch from `stream` and returning total rows written.
      # Closes `stream` in any case.
      #
      # ```
      # io = IO::Memory.new
      # stream = Arrow::ArrayBatchStream.new(schema, [batch])
      # rows = Arrow::Parquet::Writer.write_stream(stream, io, pool: pool)
      # ```
      def self.write_stream(
        stream : Arrow::BatchStream,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        meta = open(io, stream.schema, pool, options) do |writer|
          while batch = stream.next_batch
            begin
              writer.write(batch)
            ensure
              batch.release
            end
          end
        end
        meta.num_rows
      ensure
        # Also if the writer refuses the schema.
        stream.close
      end

      # Direct in-memory batch writer avoiding fiber/channel stream overhead.
      # Does NOT take ownership of caller-supplied `batches`.
      def self.write_batches(
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        io : IO,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        open(io, schema, pool, options) do |writer|
          batches.each { |batch| writer.write(batch) }
        end.num_rows
      end

      # Writes `batches` to an `ObjectStore` at `path` and returns total rows written.
      #
      # ```
      # store = ObjectStore::MemoryObjectStore.new
      # rows = Arrow::Parquet::Writer.write_to_store(store, "events.parquet", [batch], schema, pool: pool)
      # ```
      def self.write_to_store(
        store : ::ObjectStore,
        path : String,
        batches : Array(Arrow::RecordBatch),
        schema : Arrow::Schema,
        pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        options : WriterOptions = WriterOptions.new,
      ) : Int64
        rows = 0_i64
        store.open_write(path) do |io|
          rows = write_batches(batches, schema, io, pool, options)
        end
        rows
      end

      # The schema of the batches.
      getter schema : Arrow::Schema
      # Number of rows given to `#write` so far.
      getter row_count = 0_i64
      # Number of bytes written so far. The last rows may not be part of that yet.
      getter bytes_written = 0_i64
      # Whether no more batches can be written.
      getter? closed = false

      @elements : Array(SchemaElement)
      @tree : SchemaTree
      @sorting : Array(RowGroupMeta::SortingColumn)?
      @scratch : Scratch?
      @cipher : FileCipher?
      # What encrypts the pages of the current column.
      @page_cipher : PartCipher?
      # Number of the next data page of the current column.
      @page_number = 0

      # Starts a file in `io`. `#close` finishes it, and `#abort` frees everything if
      # that is not to be.
      def initialize(
        @io : IO,
        @schema : Arrow::Schema,
        @pool : Arrow::MemoryPool = Arrow::MemoryPool.default,
        @options : WriterOptions = WriterOptions.new,
      )
        @elements = SchemaTree.elements_for(@schema, @options.field_ids)
        @tree = SchemaTree.build(@elements)
        @row_groups = [] of RowGroupMeta
        @indexes = [] of PendingIndex
        @buffered = [] of Arrow::RecordBatch
        @buffered_rows = 0
        check_options
        @cipher = @options.encryption.try(&.start(@tree))
        @scratch = Scratch.acquire
        begin
          emit(magic)
        rescue ex
          abort
          raise ex
        end
      end

      private def magic : Bytes
        cipher = @cipher
        cipher && !cipher.plaintext_footer? ? ENCRYPTED_MAGIC : MAGIC
      end

      private def check_options : Nil
        @options.field_ids.each_key do |path|
          raise SchemaError.new("There is no column #{path.inspect} to give a field ID") unless @tree.find(path)
        end
        @options.column_encodings.each do |path, encoding|
          leaves = @tree.leaves.select { |leaf| leaf.dotted_path == path }
          raise SchemaError.new("There is no column #{path.inspect} to encode") if leaves.empty?
          physical = leaves[0].element.physical_type.not_nil!
          if encoding.alp? || !Encodings.supported?(encoding, physical)
            raise UnsupportedError.new("Column #{path.inspect} cannot be written as #{encoding}")
          end
        end
        return if @options.sorting_columns.empty?
        @sorting = @options.sorting_columns.map do |column|
          leaf = @tree.leaves.find { |candidate| candidate.dotted_path == column.path }
          raise SchemaError.new("There is no column #{column.path.inspect} to sort by") unless leaf
          RowGroupMeta::SortingColumn.new(leaf.leaf_index, column.descending, column.nulls_first)
        end
      end

      # Adds the rows of `batch`, which still belongs to the caller. They are written
      # as soon as there are enough of them for a row group. If that fails, the file cannot
      # be finished any more, as rows would be missing in it.
      def write(batch : Arrow::RecordBatch) : Nil
        raise Error.new("Parquet writer is closed") if closed?
        begin
          add(batch)
        rescue ex
          abort
          raise ex
        end
      end

      private def add(batch : Arrow::RecordBatch) : Nil
        size = batch.row_count
        start = 0
        while start < size
          count = Math.min(size - start, @options.row_group_size - @buffered_rows)
          @buffered << (count == size ? batch.retain : batch.slice(start, count))
          @buffered_rows += count
          @row_count += count
          start += count
          flush if @buffered_rows == @options.row_group_size
        end
      end

      # Writes the rows so far as a row group, even if there could be more in it. If that
      # fails, these rows are lost, so that the file cannot be finished any more.
      def flush : Nil
        raise Error.new("Parquet writer is closed") if closed?
        return if @buffered.empty?
        begin
          write_buffered
        rescue ex
          abort
          raise ex
        else
          discard
        end
      end

      # Writes what is left and the footer. Returns the metadata of the file.
      def close : FileMetaData
        raise Error.new("Parquet writer is closed") if closed?
        begin
          flush
          write_indexes
          meta = FileMetaData.new(
            @elements, @row_count, @row_groups,
            version: @options.data_page_version == 2 ? 2 : 1, key_value_metadata: file_metadata,
          )
          footer = write_footer(meta)
          footer.write_bytes(footer.bytesize, IO::ByteFormat::LittleEndian)
          footer.write(magic)
          emit(footer.to_slice)
          meta
        ensure
          abort
        end
      end

      private def write_footer(meta : FileMetaData) : IO::Memory
        footer = IO::Memory.new
        w = Thrift::Writer.new(footer)
        unless cipher = @cipher
          meta.write_thrift(w)
          return footer
        end
        if cipher.plaintext_footer?
          meta.encryption_algorithm = cipher.algorithm
          meta.footer_key_metadata = cipher.footer_key_metadata
          meta.write_thrift(w)
          footer.write(cipher.sign_footer(footer.to_slice))
        else
          w.write_struct_begin
          w.write_field_header(1_i16, Thrift::STRUCT)
          cipher.algorithm.write_thrift(w)
          cipher.footer_key_metadata.try { |metadata| w.write_binary_field(2_i16, metadata) }
          w.write_struct_end
          plain = IO::Memory.new
          meta.write_thrift(Thrift::Writer.new(plain))
          footer.write(cipher.seal_footer(plain.to_slice))
        end
        footer
      end

      # Frees all memory without finishing the file. Does nothing after `#close`.
      def abort : Nil
        @closed = true
        discard
        @scratch.try(&.close)
        @scratch = nil
      end

      private def discard : Nil
        @buffered.each(&.release)
        @buffered.clear
        @buffered_rows = 0
      end

      private def file_metadata : Hash(String, String)
        merged = {} of String => String
        @schema.metadata.try { |own| merged.merge!(own) }
        merged.merge!(@options.key_value_metadata)
        merged[ArrowSchema::KEY] = ArrowSchema.encode(@schema) if @options.store_arrow_schema?
        merged
      end

      private def scratch : Scratch
        @scratch || raise Error.new("Parquet writer is closed")
      end

      private def emit(bytes : Bytes) : Nil
        @io.write(bytes)
        @bytes_written += bytes.size
      end

      # Writes a Thrift structure and returns its size.
      private def emit_struct(value, & : Bytes -> Bytes) : Int32
        io = scratch.header_io
        io.clear
        value.write_thrift(Thrift::Writer.new(io))
        bytes = yield io.to_slice
        emit(bytes)
        bytes.size
      end

      private def emit_struct(value, chunk : ColumnChunkMeta, part : EncryptedPart) : Int32
        emit_struct(value) { |bytes| (cipher = chunk.cipher) ? cipher.seal(part, bytes) : bytes }
      end

      private def write_buffered : Nil
        if @buffered.size == 1 && @buffered[0].selection.nil?
          check_columns(@buffered[0])
          write_split(@buffered[0])
          return
        end
        dense = Gather.concat_batches(@buffered, @schema, @pool)
        begin
          check_columns(dense)
          write_split(dense)
        ensure
          dense.release
        end
      end

      # Writes `batch` as one row group, or as several if a column would need more
      # memory than is reasonable for readers.
      private def write_split(batch : Arrow::RecordBatch) : Nil
        rows = batch.row_count
        if rows < 2 || batch.columns.all? { |col| plain_size(col) <= Reader::MAX_PAGE_BYTES }
          write_row_group(batch)
          return
        end
        { {0, rows // 2}, {rows // 2, rows - rows // 2} }.each do |offset, count|
          half = batch.slice(offset, count)
          begin
            write_split(half)
          ensure
            half.release
          end
        end
      end

      # Upper bound of the uncompressed size of the largest leaf column of `col`.
      private def plain_size(col : Arrow::ColumnArray) : Int64
        rows = col.length.to_i64
        levels = rows // 4 + 64
        case col
        when Arrow::Utf8ViewArray, Arrow::BinaryViewArray
          total = levels + rows * (4 + Arrow::StringView::INLINE_MAX_LEN)
          unless col.data_buffers.empty?
            views = col.views_ptr
            col.length.times { |i| total += views[i].length }
          end
          total
        when Arrow::StructArray
          col.children.max_of { |child| plain_size(child) } + levels
        when Arrow::ListArray then elements_size(col.offsets_ptr, col.length, [col.values]) + levels
        when Arrow::MapArray  then elements_size(col.offsets_ptr, col.length, col.entries.children) + levels
        when Arrow::FixedSizeListArray
          part = col.values.slice(0, col.length * col.list_size)
          begin
            plain_size(part) + levels
          ensure
            part.release
          end
        when Arrow::ListViewArray
          total = 0_i64
          col.length.times { |i| total += col.list_length(i) }
          levels + total * average_size(col.values)
        when Arrow::FixedSizeBinaryArray then levels + rows * col.byte_width
        when Arrow::DictionaryArray, Arrow::ConstantArray, Arrow::RunEndEncodedArray
          single = col.is_a?(Arrow::ConstantArray) ? col.value : col.values
          levels + rows * average_size(single)
        else
          levels + rows * Math.max(4, col.data_type.primitive_byte_width || 16)
        end
      ensure
        Arrow.keep_alive(col)
      end

      private def average_size(col : Arrow::ColumnArray) : Int64
        col.length == 0 ? 1_i64 : plain_size(col) // col.length + 1
      end

      private def elements_size(offsets : Int32*, length : Int32, children : Array(Arrow::ColumnArray)) : Int64
        children.max_of do |child|
          part = child.slice(offsets[0], offsets[length] - offsets[0])
          begin
            plain_size(part)
          ensure
            part.release
          end
        end
      end

      # Raises unless the columns of `batch` are what the schema declares, as the
      # file would otherwise be corrupt.
      private def check_columns(batch : Arrow::RecordBatch) : Nil
        if batch.column_count != @schema.size
          raise SchemaError.new("Parquet schema has #{@schema.size} fields, got #{batch.column_count} columns")
        end
        @schema.fields.each_with_index do |field, i|
          col, dt = batch[i], field.data_type
          unless same_storage?(col.data_type, dt)
            raise SchemaError.new("Column #{field.name.inspect} is #{col.data_type}, but the Parquet schema declares #{dt}")
          end
          if !field.nullable? && col.null_count > 0
            raise SchemaError.new("Non-nullable column #{field.name.inspect} contains #{col.null_count} nulls")
          end
        end
      end

      # Whether Parquet stores values of both types in the same way.
      private def same_storage?(a : Arrow::DataType, b : Arrow::DataType) : Bool
        a, b = value_type(a), value_type(b)
        return a.list_like? && b.list_like? && same_storage?(a.list_element_type, b.list_element_type) if a.list_like? || b.list_like?
        return false if a.kind != b.kind
        case a.kind
        when .map?
          same_storage?(a.map_key_type, b.map_key_type) && same_storage?(a.map_value_type, b.map_value_type)
        when .struct?
          own, other = a.struct_fields, b.struct_fields
          own.size == other.size && own.each_with_index.all? { |field, i| field[0] == other[i][0] && same_storage?(field[1], other[i][1]) }
        else
          # The number of digits may differ, which is checked for each value.
          a.time_unit == b.time_unit && a.scale == b.scale && a.fixed_size == b.fixed_size
        end
      end

      private def value_type(type : Arrow::DataType) : Arrow::DataType
        while type.dictionary? || type.run_end_encoded?
          type = type.dictionary? ? type.dict_value_type : type.run_value_type
        end
        type
      end

      private def write_row_group(batch : Arrow::RecordBatch) : Nil
        start = @bytes_written
        chunks = [] of ColumnChunkMeta
        blooms = [] of {Int32, SplitBlockBloomFilter}
        @tree.fields.each_with_index do |field, i|
          columns = Shredder.new(@pool).shred(field, batch[i])
          begin
            columns.each { |column| chunks << write_column(column, blooms) }
          ensure
            columns.each(&.release)
          end
        end

        # After all column chunks, so that those stay next to each other.
        blooms.each do |column, bloom|
          bitset = bloom.to_bytes
          meta = chunks[column]
          meta.bloom_filter_offset = @bytes_written
          size = emit_struct(BloomFilterHeader.new(bitset.size), meta, EncryptedPart::BloomFilterHeader)
          bitset = meta.cipher.try(&.seal(:bloom_filter_bitset, bitset)) || bitset
          meta.bloom_filter_length = size + bitset.size
          emit(bitset)
          chunks[column] = meta
        end

        group = RowGroupMeta.new(chunks, chunks.sum(0_i64, &.total_uncompressed_size), batch.row_count.to_i64)
        group.total_compressed_size = chunks.sum(0_i64, &.total_compressed_size)
        group.file_offset = start
        group.sorting_columns = @sorting
        group.ordinal = @row_groups.size.to_i16 if @row_groups.size <= Int16::MAX
        @row_groups << group
      end

      # Writes a column chunk, encrypted if it has a key.
      private def write_column(column : ShreddedColumn, blooms : Array({Int32, SplitBlockBloomFilter})) : ColumnChunkMeta
        node = column.node
        info = @cipher.try(&.key_info(node))
        return write_pages(column, blooms) unless info && (file_cipher = @cipher)
        cipher = file_cipher.column(@row_groups.size, node, info).not_nil!
        @page_cipher = cipher.start
        @page_number = 0
        begin
          meta = write_pages(column, blooms)
        ensure
          @page_cipher.try(&.close)
          @page_cipher = nil
        end
        meta.encrypted = true
        meta.key_info = info unless file_cipher.algorithm.duckdb?
        meta.cipher = cipher
        meta
      end

      # Writes all pages of a column.
      private def write_pages(column : ShreddedColumn, blooms : Array({Int32, SplitBlockBloomFilter})) : ColumnChunkMeta
        node = column.node
        values = stored_values(column.values, node)
        begin
          encoding = @options.column_encodings[node.dotted_path]? || Encoding::Plain
          dictionary = DictionaryEncoder.encode_column(values, @pool) if @options.use_dictionary? && encoding.plain?
          for_duckdb = @cipher.try(&.algorithm.duckdb?) || false
          # DuckDB takes encrypted filters for damaged ones.
          if !for_duckdb && @options.bloom_filter_columns.includes?(node.dotted_path) && bloom_filter?(values)
            distinct = dictionary ? dictionary[1] : values.length - values.null_count
            bloom = SplitBlockBloomFilter.for_expected_ndv(distinct.to_i64, @options.bloom_filter_fpp)
            insert(bloom, values, node.element)
            blooms << {node.leaf_index, bloom}
          end

          start = @bytes_written
          raw_size = 0_i64
          if dictionary
            plain, count, indices, _ = dictionary
            raw_size += write_page(PageType::DictionaryPage, Encoding::Plain, Bytes.empty, plain, count, 0, 0)
            bounds = DictionaryBounds.new(plain, count, node.element)
            bit_width = DictionaryEncoder.bit_width_for_count(count)
          end

          data_start = @bytes_written
          summaries = [] of PageSummary
          locations = [] of PageLocation
          row = 0_i64
          # DuckDB cannot read encrypted chunks that have a dictionary and several data pages.
          each_page(column, values, whole: for_duckdb && !dictionary.nil?) do |page|
            page_start = @bytes_written
            nulls = (page.count - page.values).to_i64
            if indices && bounds && bit_width
              part = Slice.new(indices.to_unsafe + page.value_start, page.values)
              stats = bounds.page(part, nulls)
              scratch.values_io.clear
              RleDefLevels.encode_rle_hybrid_indices(part, bit_width, scratch.values_io)
              raw_size += write_data_page(column, page, Encoding::RleDictionary, scratch.values_io.to_slice)
            else
              part = nested_part(column, page, values)
              begin
                stats, size = write_values(column, page, part, encoding)
                stats.null_count = nulls
                raw_size += size
              ensure
                part.release
              end
            end
            summaries << PageSummary.new(stats, page.values)
            locations << PageLocation.new(page_start, (@bytes_written - page_start).to_i32, row)
            row += page.rows
          end

          # There is no order for some types, for which bounds would mislead readers.
          summaries.map! { |page| PageSummary.new(page.statistics.without_bounds, page.values) } unless node.element.ordered?
          order = BoundOrder.new(node.element)
          if @options.write_page_index?
            @indexes << PendingIndex.new(@row_groups.size, node.leaf_index, order.index(summaries), OffsetIndex.new(locations))
          end
          encodings = [Encoding::Rle, Encoding::Plain]
          encodings << Encoding::RleDictionary if dictionary
          encodings << encoding unless encodings.includes?(encoding)
          ColumnChunkMeta.new(
            physical_type: node.element.physical_type.not_nil!,
            encodings: encodings,
            path_in_schema: node.path,
            codec: @options.compression,
            num_values: column.count.to_i64,
            total_uncompressed_size: raw_size,
            total_compressed_size: @bytes_written - start,
            data_page_offset: data_start,
            statistics: order.merge(summaries),
            dictionary_page_offset: dictionary ? start : nil,
            type_length: node.element.type_length,
          )
        ensure
          values.release
        end
      end

      private def nested_part(column : ShreddedColumn, page : Page, values : Arrow::ColumnArray) : Arrow::ColumnArray
        column.nested? ? values.slice(page.value_start, page.values) : values.slice(page.start, page.count)
      end

      # Yields the parts of the column that become a page each, or all of it if `whole`.
      private def each_page(column : ShreddedColumn, values : Arrow::ColumnArray, whole : Bool, & : Page ->) : Nil
        if column.count == 0
          yield Page.new(0, 0, 0, 0, 0)
        elsif whole
          present = values.null_count == 0 ? values.length : values.length - nulls_in(values, 0, values.length)
          rows = column.reps.try(&.count(0)) || column.count
          yield Page.new(0, column.count, 0, present, rows)
        elsif column.nested?
          each_nested_page(column, values) { |page| yield page }
        else
          start = 0
          value_start = 0
          while start < column.count
            count = rows_that_fit(values, start)
            present = values.null_count == 0 ? count : count - nulls_in(values, start, count)
            yield Page.new(start, count, value_start, present, count)
            start += count
            value_start += present
          end
        end
      end

      private def nulls_in(values : Arrow::ColumnArray, start : Int32, count : Int32) : Int32
        return count if values.is_a?(Arrow::NullColumnArray)
        part = values.slice(start, count)
        part.null_count
      ensure
        part.try(&.release)
      end

      # Returns the number of rows from `start` on that go into a page.
      private def rows_that_fit(values : Arrow::ColumnArray, start : Int32) : Int32
        count = Math.min(values.length - start, @options.page_rows)
        if values.is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
          views = values.views_ptr + start
          size = 0_i64
          count.times do |i|
            size += 4 + views[i].length
            return i + 1 if size >= @options.page_size
          end
          count
        else
          Math.min(count, Math.max(1, @options.page_size // value_width(values)))
        end
      ensure
        Arrow.keep_alive(values)
      end

      private def value_width(values : Arrow::ColumnArray) : Int32
        Math.max(1, values.data_type.primitive_byte_width || values.data_type.fixed_size || 16)
      end

      private def each_nested_page(column : ShreddedColumn, values : Arrow::ColumnArray, & : Page ->) : Nil
        defs, reps = column.defs, column.reps
        highest = column.node.def_level
        views = values.views_ptr if values.is_a?(Arrow::Utf8ViewArray | Arrow::BinaryViewArray)
        width = value_width(values)
        start = value_start = value = 0
        rows = 0
        size = 0_i64
        column.count.times do |i|
          if reps.nil? || reps.unsafe_fetch(i) == 0
            if rows == @options.page_rows || size >= @options.page_size
              yield Page.new(start, i - start, value_start, value - value_start, rows)
              start, value_start = i, value
              rows = 0
              size = 0_i64
            end
            rows += 1
          end
          size += 1
          if defs.unsafe_fetch(i) == highest
            size += views ? 4 + views[value].length : width
            value += 1
          end
        end
        yield Page.new(start, column.count - start, value_start, value - value_start, rows)
      ensure
        Arrow.keep_alive(values)
      end

      # Whether a filter can be made for `values`, in the form in which they are stored.
      # Parquet defines no hash of booleans, and parquet-mr fails if it finds a filter there.
      private def bloom_filter?(values : Arrow::ColumnArray) : Bool
        return false if values.is_a?(Arrow::BooleanArray)
        Hasher.supported_type?(values.data_type) || values.data_type.time? || values.data_type.decimal? || values.data_type.fixed_size_binary?
      end

      # Adds the hash of each value as it is stored, which is what readers look for.
      private def insert(bloom : SplitBlockBloomFilter, values : Arrow::ColumnArray, element : SchemaElement) : Nil
        case values
        when Arrow::FixedSizeBinaryArray
          values.length.times { |i| bloom.insert_hash(Hasher.hash_slice(values.raw_bytes(i))) unless values.null?(i) }
        when Arrow::Decimal128Array
          values.length.times do |i|
            next if values.null?(i)
            bloom.insert_hash(DecimalCodec.bloom_hash(values.raw_value(i), element.physical_type, element.type_length))
          end
        else
          bloom.insert_column(values)
        end
      end

      # Returns the values as Parquet can store them.
      private def stored_values(values : Arrow::ColumnArray, node : SchemaNode) : Arrow::ColumnArray
        type = values.data_type
        case type.kind
        when .timestamp?, .time32?
          # Parquet has no unit for seconds.
          return values.retain unless type.time_unit.try(&.second?)
          if type.kind.time32?
            convert(values.as(Arrow::Int32Array), Arrow::DataType.time32, Int32) { |value| value * 1000 }
          else
            convert(values.as(Arrow::Int64Array), Arrow::DataType.timestamp(:millisecond, type.timezone), Int64) { |value| value * 1000 }
          end
        when .date64?
          convert(values.as(Arrow::Int64Array), Arrow::DataType.date32, Int32) do |millis|
            days, rest = millis.divmod(MILLIS_PER_DAY)
            raise Error.new("Column #{node.dotted_path.inspect} has a Date64 value of #{millis} ms, which is no whole day") if rest != 0
            days.to_i32
          end
        when .decimal32?, .decimal64?, .decimal128?, .decimal256?
          if node.data_type.decimal128?
            stored = DecimalCodec.as_decimal128(values, node.data_type, @pool)
            stored.same?(values) ? values.retain : stored
          else
            DecimalCodec.as_bytes(values.as(Arrow::Int256Array), node.element.type_length.not_nil!, @pool)
          end
        when .float16?
          Arrow::Handles.collect do |handles|
            cells = handles.add(values.as(Arrow::Float16Array).values.retain)
            validity = handles.add(values.validity.try(&.retain))
            Arrow::FixedSizeBinaryArray.new(cells, values.length, validity, Arrow::DataType.fixed_size_binary(2))
          end
        else
          values.retain
        end
      end

      # Returns `values` after the block converted each of them.
      private def convert(values : Arrow::PrimitiveArray(T), type : Arrow::DataType, to : U.class, & : T -> U) : Arrow::PrimitiveArray(U) forall T, U
        buffer = Arrow::AlignedBuffer.allocate(values.length.to_i64 * sizeof(U), pool: @pool, zero: false)
        begin
          target = buffer.as_ptr(U)
          values.length.times { |i| target[i] = values.null?(i) ? U.zero : yield values.raw_value(i) }
          Arrow::Handles.collect do |handles|
            Arrow::PrimitiveArray(U).new(buffer, values.length, handles.add(values.validity.try(&.retain)), type)
          end
        rescue ex : OverflowError
          buffer.release
          raise Error.new("A value of #{values.data_type} does not fit the #{type} that Parquet stores", cause: ex)
        rescue ex
          buffer.release
          raise ex
        end
      ensure
        Arrow.keep_alive(buffer)
      end

      # Writes the values in PLAIN encoding and returns their statistics.
      private def encode_plain(values : Arrow::ColumnArray, io : IO, element : SchemaElement) : ColumnStatistics
        case values
        when Arrow::FixedSizeBinaryArray then PlainCodec.encode_fixed(values, io, element)
        else                                  PlainCodec.encode_column(values, io)
        end
      rescue ex : OverflowError | IO::EOFError
        raise too_large(cause: ex)
      end

      private def too_large(size : Int64? = nil, cause : Exception? = nil) : UnsupportedError
        UnsupportedError.new("A Parquet page cannot hold #{size || "that many"} bytes, and values are not split", cause: cause)
      end

      # Encodes and writes `values` as a page. Returns their statistics and the
      # uncompressed size of the page.
      private def write_values(column : ShreddedColumn, page : Page, values : Arrow::ColumnArray, encoding : Encoding) : {ColumnStatistics, Int64}
        if encoding.plain?
          if found = PlainCodec.encode_column_zero_copy?(values)
            plain, stats = found
            return {stats, write_data_page(column, page, encoding, plain)}
          elsif @options.data_page_version != 2
            # Put the values right behind the levels, without a copy.
            io = scratch.page_io
            io.clear
            write_levels(column, page, io)
            stats = encode_plain(values, io, column.node.element)
            return {stats, write_page(PageType::DataPage, encoding, Bytes.empty, io.to_slice, page.count, 0, page.rows)}
          end
        end

        io = scratch.values_io
        io.clear
        if encoding.plain?
          stats = encode_plain(values, io, column.node.element)
        else
          plain_io = scratch.plain_io
          plain_io.clear
          element = column.node.element
          stats = encode_plain(values, plain_io, element)
          Encodings.encode(plain_io.to_slice, encoding, element.physical_type.not_nil!, element.type_length, io, page.values)
        end
        {stats, write_data_page(column, page, encoding, io.to_slice)}
      end

      private def write_data_page(column : ShreddedColumn, page : Page, encoding : Encoding, values : Bytes) : Int64
        io = scratch.page_io
        io.clear
        write_levels(column, page, io)
        if @options.data_page_version == 2
          write_page(PageType::DataPageV2, encoding, io.to_slice, values, page.count, page.count - page.values, page.rows)
        elsif io.bytesize == 0
          write_page(PageType::DataPage, encoding, Bytes.empty, values, page.count, 0, page.rows)
        else
          size = io.bytesize.to_i64 + values.size
          raise too_large(size) if size > Int32::MAX - 1024
          io.write(values)
          write_page(PageType::DataPage, encoding, Bytes.empty, io.to_slice, page.count, 0, page.rows)
        end
      end

      @rep_size = 0
      @def_size = 0

      # Writes repetition and definition levels, each after its size in version 1.
      private def write_levels(column : ShreddedColumn, page : Page, io : IO::Memory) : Nil
        node = column.node
        @rep_size = @def_size = 0
        if column.nested?
          if reps = column.reps
            @rep_size = write_runs(reps[page.start, page.count], node.rep_level, io)
          end
          @def_size = write_runs(column.defs[page.start, page.count], node.def_level, io) if node.def_level > 0
        elsif node.nullable?
          part = column.values.slice(page.start, page.count)
          begin
            if @options.data_page_version == 2
              levels = RleDefLevels.encode_raw(part)
              io.write(levels)
              @def_size = levels.size
            else
              RleDefLevels.encode(part, io)
            end
          ensure
            part.release
          end
        end
      end

      private def write_runs(levels : Bytes, max : Int32, io : IO::Memory) : Int32
        start = io.pos
        io.write_bytes(0, IO::ByteFormat::LittleEndian) if @options.data_page_version != 2
        from = io.pos
        Levels.encode(levels, max, io)
        size = io.pos - from
        IO::ByteFormat::LittleEndian.encode(size, io.to_slice[start, 4]) if from != start
        size
      end

      # Writes a page of `levels`, which are not compressed, and `body`. Returns its
      # uncompressed size with the header.
      private def write_page(type : PageType, encoding : Encoding, levels : Bytes, body : Bytes, count : Int32, nulls : Int32, rows : Int32) : Int64
        size = levels.size.to_i64 + body.size
        raise too_large(size) if size > Int32::MAX - 1024

        stored = scratch.compress(body, @options)
        compressed = !@options.compression.uncompressed?
        if type.data_page_v2? && stored.size >= body.size
          # Only this version can say that a page is not compressed.
          stored = body
          compressed = false
        end
        if cipher = @page_cipher
          part = type.dictionary_page? ? EncryptedPart::DictionaryPage : EncryptedPart::DataPage
          if type.data_page_v2? && @cipher.try(&.plaintext_levels?)
            stored = cipher.seal(part, @page_number, Bytes.empty, stored)
          else
            stored = cipher.seal(part, @page_number, levels, stored)
            levels = Bytes.empty
          end
        end
        header = PageHeader.new(
          uncompressed_page_size: size.to_i32,
          compressed_page_size: levels.size + stored.size - (cipher.try(&.unstated_bytes) || 0),
          num_values: count,
          page_type: type,
          encoding: encoding,
          num_nulls: nulls,
          num_rows: rows,
          definition_levels_byte_length: type.data_page_v2? ? @def_size : 0,
          repetition_levels_byte_length: type.data_page_v2? ? @rep_size : 0,
          is_compressed: compressed,
        )
        if @options.write_page_checksums?
          header.crc = Crc32.update(stored, Crc32.update(levels))
        end
        header_size = emit_struct(header) do |bytes|
          next bytes unless cipher
          next cipher.seal(:dictionary_page_header, 0, bytes) if type.dictionary_page?
          @page_number += 1
          cipher.seal(:data_page_header, @page_number - 1, bytes)
        end
        emit(levels)
        emit(stored)
        size + header_size
      end

      # Writes the page indexes of all row groups, which come before the footer.
      private def write_indexes : Nil
        @indexes.each do |index|
          next unless bounds = index.bounds
          update_chunk(index) do |chunk|
            chunk.column_index_offset = @bytes_written
            chunk.column_index_length = emit_struct(bounds, chunk, EncryptedPart::ColumnIndex)
            chunk
          end
        end
        @indexes.each do |index|
          update_chunk(index) do |chunk|
            chunk.offset_index_offset = @bytes_written
            chunk.offset_index_length = emit_struct(index.pages, chunk, EncryptedPart::OffsetIndex)
            chunk
          end
        end
        @indexes.clear
      end

      private def update_chunk(index : PendingIndex, & : ColumnChunkMeta -> ColumnChunkMeta) : Nil
        columns = @row_groups[index.row_group].columns
        columns[index.column] = yield columns[index.column]
      end
    end

    # Backwards-compatible alias for `Arrow::Parquet::Writer`.
    alias ParquetWriter = Writer
  end
end
