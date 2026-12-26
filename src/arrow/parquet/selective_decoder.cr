require "./gather"

module Arrow
  module Parquet
    # Decodes chosen rows of a data page without materializing the others.
    #
    # :nodoc:
    module SelectiveDecoder
      extend self

      # Below one selected row in this many, dictionary indices are looked up
      # one by one instead of unpacking all of them.
      SPARSE_RATIO = 4

      # Decodes `rows` of a page without NULLs, or returns `nil` if there is no
      # quicker way than decoding the whole page.
      def decode(
        data : Bytes,
        encoding : Encoding,
        chunk : ColumnChunkMeta,
        dt : Arrow::DataType,
        num_values : Int32,
        dict : Arrow::ColumnArray?,
        pool : Arrow::MemoryPool,
        sc : Reader::Scratch,
        rows : Reader::PageRows,
      ) : Arrow::ColumnArray?
        case encoding
        when .plain?
          decode_plain(data, chunk, dt, pool, sc, rows)
        when .plain_dictionary?, .rle_dictionary?
          return nil unless dict
          bit_width = data.empty? ? 0 : data[0].to_i32
          indices = if rows.size.to_i64 * SPARSE_RATIO < num_values
                      ptr = sc.ensure_dict_idx_buf(rows.size)
                      lookup_indices(data, bit_width, rows, ptr)
                      ptr
                    else
                      ptr = sc.ensure_dict_idx_buf(num_values)
                      RleDefLevels.decode_rle_hybrid_indices_bytes(data, 1, bit_width, num_values, ptr)
                      # Rows are ascending, so this never overwrites an index still needed.
                      rows.size.times { |i| ptr[i] = ptr[rows[i]] }
                      ptr
                    end
          Reader.gather_dictionary_values(dict, indices, dt, rows.size, rows.size, nil, pool)
        end
      end

      # Returns `rows` of the fully decoded page `col`, which is released.
      def take(col : Arrow::ColumnArray, rows : Reader::PageRows, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        buf = Arrow::AlignedBuffer.allocate(rows.size.to_i64 * sizeof(UInt32), pool: pool, zero: false)
        ptr = buf.as_ptr(UInt32)
        rows.size.times { |i| ptr[i] = rows[i].to_u32! }
        selection = Arrow::SelectionVector.new(buf, rows.size)
        begin
          Gather.take(col, selection, pool)
        ensure
          selection.release
        end
      ensure
        col.release
      end

      # Looks up the dictionary index of each of `rows` in the RLE / bit-packed
      # runs that follow the leading bit width byte of `data`.
      private def lookup_indices(data : Bytes, bit_width : Int32, rows : Reader::PageRows, dst : Pointer(UInt32)) : Nil
        count = rows.size
        if bit_width == 0
          count.times { |i| dst[i] = 0_u32 }
          return
        end
        raise Error.new("Invalid Parquet dictionary index bit width #{bit_width}") if bit_width > 32

        ptr = data.to_unsafe
        limit = data.size.to_i64
        pos = 1_i64
        run_start = 0_i64
        mask = (1_u64 << bit_width) - 1
        i = 0
        while i < count
          header = 0_u64
          shift = 0
          loop do
            raise Error.new("Unexpected EOF in Parquet dictionary indices") if pos >= limit || shift > 28
            byte = ptr[pos]
            pos += 1
            header |= (byte & 0x7F_u8).to_u64 << shift
            break if byte < 0x80_u8
            shift += 7
          end

          if header.even?
            run_end = run_start + (header >> 1).to_i64
            width = (bit_width + 7) // 8
            raise Error.new("Unexpected EOF in Parquet dictionary indices") if pos + width > limit
            value = 0_u32
            width.times { |b| value |= ptr[pos + b].to_u32 << (b * 8) }
            pos += width
            while i < count && rows[i] < run_end
              dst[i] = value
              i += 1
            end
          else
            groups = (header >> 1).to_i64
            run_end = run_start + groups * 8
            run_bytes = groups * bit_width
            # A last run may be cut off after its last value.
            whole = pos + run_bytes <= limit
            while i < count && rows[i] < run_end
              bit = (rows[i] - run_start) * bit_width
              if !whole && bit + bit_width > (limit - pos) * 8
                raise Error.new("Unexpected EOF in Parquet dictionary indices")
              end
              at = pos + (bit >> 3)
              word = 0_u64
              Intrinsics.memcpy(pointerof(word).as(Void*), (ptr + at).as(Void*), Math.min(8_i64, limit - at).to_u64, false)
              dst[i] = ((word >> (bit & 7)) & mask).to_u32!
              i += 1
            end
            pos += run_bytes
          end
          run_start = run_end
        end
      end

      private def decode_plain(
        data : Bytes,
        chunk : ColumnChunkMeta,
        dt : Arrow::DataType,
        pool : Arrow::MemoryPool,
        sc : Reader::Scratch,
        rows : Reader::PageRows,
      ) : Arrow::ColumnArray?
        case dt.kind
        when .int32?, .date32?, .time32?                then gather_primitive(data, Int32, dt, pool, rows)
        when .int64?, .timestamp?, .duration?, .time64? then gather_primitive(data, Int64, dt, pool, rows)
        when .uint32?                                   then gather_primitive(data, UInt32, dt, pool, rows)
        when .uint64?                                   then gather_primitive(data, UInt64, dt, pool, rows)
        when .float32?                                  then gather_primitive(data, Float32, dt, pool, rows)
        when .float64?                                  then gather_primitive(data, Float64, dt, pool, rows)
        when .decimal128?
          case chunk.physical_type
          when .int32? then gather_decimal(data, Int32, dt, pool, rows)
          when .int64? then gather_decimal(data, Int64, dt, pool, rows)
          end
        when .utf8_view?, .binary_view?
          gather_strings(data, dt, pool, sc, rows)
        end
      end

      private def gather_primitive(data : Bytes, type : T.class, dt : Arrow::DataType, pool : Arrow::MemoryPool, rows : Reader::PageRows) : Arrow::ColumnArray forall T
        Arrow::PrimitiveArray(T).new(gather(data, T, T, pool, rows), rows.size, nil, dt)
      end

      private def gather_decimal(data : Bytes, type : T.class, dt : Arrow::DataType, pool : Arrow::MemoryPool, rows : Reader::PageRows) : Arrow::ColumnArray forall T
        Arrow::Decimal128Array.new(gather(data, T, Int128, pool, rows), rows.size, nil, dt)
      end

      # Copies the fixed-width values of `rows` into a new buffer of `Dst` values.
      private def gather(data : Bytes, src : Src.class, dst : Dst.class, pool : Arrow::MemoryPool, rows : Reader::PageRows) : Arrow::AlignedBuffer forall Src, Dst
        count = rows.size
        raise IO::EOFError.new if (rows[count - 1].to_i64 + 1) * sizeof(Src) > data.size
        buf = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(Dst), pool: pool, zero: false)
        values = buf.as_ptr(Dst)
        ptr = data.to_unsafe
        i = 0
        while i < count
          value = uninitialized Src
          Intrinsics.memcpy(pointerof(value).as(Void*), (ptr + rows[i].to_i64 * sizeof(Src)).as(Void*), sizeof(Src).to_u64, false)
          values[i] = Dst.new!(value)
          i &+= 1
        end
        buf
      end

      # Gathers length-prefixed strings, keeping only the bytes of selected ones.
      private def gather_strings(data : Bytes, dt : Arrow::DataType, pool : Arrow::MemoryPool, sc : Reader::Scratch, rows : Reader::PageRows) : Arrow::ColumnArray
        count = rows.size
        starts = sc.ensure_dict_idx_buf(count)
        ptr = data.to_unsafe
        limit = data.size.to_i64
        pos = 0_i64
        row = 0
        long_bytes = 0_i64
        count.times do |i|
          wanted = rows[i]
          loop do
            raise IO::EOFError.new if pos + 4 > limit
            size = string_size(ptr + pos)
            raise IO::EOFError.new if size < 0 || pos + 4 + size > limit
            found = row == wanted
            if found
              starts[i] = pos.to_u32!
              long_bytes += size if size > Arrow::StringView::INLINE_MAX_LEN
            end
            pos += 4 + size
            row += 1
            break if found
          end
        end

        views_buf = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(Arrow::StringView), pool: pool, zero: false)
        begin
          buffers = [] of Arrow::AlignedBuffer
          buffers << Arrow::AlignedBuffer.allocate(long_bytes, pool: pool, zero: false) if long_bytes > 0
        rescue ex
          views_buf.release
          raise ex
        end
        views = views_buf.as_ptr(Arrow::StringView)
        written = 0
        count.times do |i|
          src = ptr + starts[i]
          size = string_size(src)
          src += 4
          if size <= Arrow::StringView::INLINE_MAX_LEN
            views[i] = Arrow::StringView.make_inline_unchecked(src, size)
          else
            Intrinsics.memcpy((buffers[0].data_ptr + written).as(Void*), src.as(Void*), size.to_u64, false)
            views[i] = Arrow::StringView.make_outline_unchecked(src, size, 0, written)
            written += size
          end
        end
        if dt.kind.binary_view?
          Arrow::BinaryViewArray.new(views_buf, buffers, count, nil)
        else
          Arrow::Utf8ViewArray.new(views_buf, buffers, count, nil)
        end
      end

      @[AlwaysInline]
      private def string_size(ptr : Pointer(UInt8)) : Int32
        size = 0_i32
        Intrinsics.memcpy(pointerof(size).as(Void*), ptr.as(Void*), 4_u64, false)
        size
      end
    end
  end
end
