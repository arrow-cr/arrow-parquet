require "arrow-array"
require "arrow-select"

module Arrow
  module Parquet
    # Picks and joins rows like `Arrow::Kernels`, also for the arrays that those do
    # not handle: `FixedSizeBinary`, `FixedSizeList`, `ListView`, `RunEndEncoded`,
    # `Float16` and `Decimal256`, on their own or nested in others.
    #
    # :nodoc:
    module Gather
      extend self

      # Yields a collector for all that has to be released if there is no result.
      private def build(& : Arrow::Handles -> Arrow::ColumnArray) : Arrow::ColumnArray
        Arrow::Handles.collect { |handles| (yield handles).as(Arrow::ColumnArray) }
      end

      # Whether `Arrow::Kernels` can do it.
      private def common?(array : Arrow::ColumnArray) : Bool
        case array
        when Arrow::FixedSizeBinaryArray, Arrow::FixedSizeListArray, Arrow::ListViewArray, Arrow::UnionArray,
             Arrow::RunEndEncodedArray, Arrow::Float16Array, Arrow::Int256Array
          false
        when Arrow::StructArray     then array.children.all? { |child| common?(child) }
        when Arrow::ListArray       then common?(array.values)
        when Arrow::MapArray        then array.entries.children.all? { |child| common?(child) }
        when Arrow::DictionaryArray then common?(array.values)
        when Arrow::ConstantArray   then common?(array.value)
        else                             true
        end
      end

      # Returns the `selection` of rows of `array`.
      def take(array : Arrow::ColumnArray, selection : Arrow::SelectionVector, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.take(array, selection, pool) if common?(array)
        rows = selection.indices_ptr
        length = array.length
        pick(array, Array(Int32).new(selection.length) { |i| check_row(rows[i], length) }, pool)
      ensure
        Arrow.keep_alive(selection)
      end

      private def check_row(row : UInt32, length : Int32) : Int32
        return row.to_i32! if row < length
        raise Arrow::IndexOutOfBoundsError.new("Selected row #{row} is outside an array of #{length} rows")
      end

      # Returns the given `rows` of `array`, each of which may be -1 for a null.
      def pick(array : Arrow::ColumnArray, rows : Array(Int32), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.take_nullable(array, rows, pool) if common?(array)
        case array
        when Arrow::FixedSizeBinaryArray
          values = copy_cells(array.values_ptr, array.byte_width, rows, pool)
          finish(array, rows, pool, values) { |validity| Arrow::FixedSizeBinaryArray.new(values, rows.size, validity, array.data_type) }
        when Arrow::Float16Array
          values = copy_cells(array.values_ptr.as(UInt8*), 2, rows, pool)
          finish(array, rows, pool, values) { |validity| Arrow::Float16Array.new(values, rows.size, validity, array.data_type) }
        when Arrow::Int256Array
          values = copy_cells(array.values_ptr.as(UInt8*), 32, rows, pool)
          finish(array, rows, pool, values) { |validity| Arrow::Int256Array.new(values, rows.size, validity, array.data_type) }
        when Arrow::StructArray
          build do |handles|
            children = array.children.map { |child| handles.add(pick(child, rows, pool)).as(Arrow::ColumnArray) }
            validity = handles.add(validity_of(array, rows, pool))
            Arrow::StructArray.new(array.field_names, children, rows.size, validity, array.data_type)
          end
        when Arrow::ListArray
          build do |handles|
            offsets, items = pick_lists(array, rows, pool) { |row| {array.offsets_ptr[row], array.offsets_ptr[row + 1]} }
            handles.add(offsets)
            values = handles.add(pick(array.values, items, pool))
            validity = handles.add(validity_of(array, rows, pool))
            Arrow::ListArray.new(offsets, values, rows.size, validity, 0, array.data_type)
          end
        when Arrow::MapArray
          build do |handles|
            offsets, items = pick_lists(array, rows, pool) { |row| {array.offsets_ptr[row], array.offsets_ptr[row + 1]} }
            handles.add(offsets)
            entries = handles.add(pick(array.entries, items, pool)).as(Arrow::StructArray)
            validity = handles.add(validity_of(array, rows, pool))
            Arrow::MapArray.new(offsets, entries, rows.size, validity, 0, array.data_type)
          end
        when Arrow::FixedSizeListArray
          size = array.list_size
          total = rows.size.to_i64 * size
          raise UnsupportedError.new("#{total} list elements are too many for one array") if total > Int32::MAX
          build do |handles|
            values = with_rows(total.to_i32, pool) do |items|
              rows.each do |row|
                size.times { |i| items << (row < 0 ? -1 : row * size + i) }
              end
              pick(array.values, items, pool)
            end
            handles.add(values)
            validity = handles.add(validity_of(array, rows, pool))
            Arrow::FixedSizeListArray.new(values, size, rows.size, validity, array.data_type)
          end
        when Arrow::ListViewArray
          build do |handles|
            offsets, items = pick_lists(array, rows, pool) { |row| array.value_range(row) }
            handles.add(offsets)
            values = handles.add(pick(array.values, items, pool))
            validity = handles.add(validity_of(array, rows, pool))
            views(offsets, values, rows.size, validity, array.data_type, pool)
          end
        when Arrow::RunEndEncodedArray
          physical = array.value_indices(pool)
          begin
            runs = physical.indices_ptr
            pick(array.values, rows.map { |row| row < 0 ? -1 : runs[row].to_i32 }, pool)
          ensure
            physical.release
          end
        when Arrow::DictionaryArray
          pick(array.values, rows.map { |row| row < 0 || array.null?(row) ? -1 : array.key_at(row) }, pool)
        when Arrow::ConstantArray
          pick(array.value, rows.map { |row| row < 0 ? -1 : 0 }, pool)
        else
          raise UnsupportedError.new("Rows of #{array.data_type} cannot be picked")
        end
      ensure
        Arrow.keep_alive(array)
      end

      # Yields an empty list for the numbers of `count` rows. Its memory counts for `pool`
      # until the block returns, as a few null lists may have any number of elements.
      def with_rows(count : Int32, pool : Arrow::MemoryPool, & : Array(Int32) -> Arrow::ColumnArray) : Arrow::ColumnArray
        reserved = Arrow::AlignedBuffer.allocate(count.to_i64 * sizeof(Int32), pool: pool, zero: false)
        begin
          yield Array(Int32).new(count)
        ensure
          reserved.release
        end
      end

      # Returns a `ListView` of lists that follow each other. Takes over all handles.
      def views(
        offsets : Arrow::AlignedBuffer,
        values : Arrow::ColumnArray,
        length : Int32,
        validity : Arrow::ValidityBitmap?,
        type : Arrow::DataType,
        pool : Arrow::MemoryPool,
      ) : Arrow::ListViewArray
        sizes = Arrow::AlignedBuffer.allocate(length.to_i64 * sizeof(Int32), pool: pool, zero: false)
        starts = offsets.as_ptr(Int32)
        length.times { |i| sizes.as_ptr(Int32)[i] = starts[i + 1] - starts[i] }
        begin
          Arrow::ListViewArray.new(offsets, sizes, values, length, validity, type)
        rescue ex
          sizes.release
          raise ex
        end
      end

      private def finish(
        array : Arrow::ColumnArray,
        rows : Array(Int32),
        pool : Arrow::MemoryPool,
        values : Arrow::AlignedBuffer,
        & : Arrow::ValidityBitmap? -> Arrow::ColumnArray
      ) : Arrow::ColumnArray
        validity = nil
        begin
          validity = validity_of(array, rows, pool)
          yield validity
        rescue ex
          validity.try(&.release)
          values.release
          raise ex
        end
      end

      private def copy_cells(src : UInt8*, width : Int32, rows : Array(Int32), pool : Arrow::MemoryPool) : Arrow::AlignedBuffer
        buffer = Arrow::AlignedBuffer.allocate(rows.size.to_i64 * width, pool: pool, zero: false)
        dst = buffer.data_ptr
        rows.each do |row|
          row < 0 ? dst.clear(width) : dst.copy_from(src + row.to_i64 * width, width)
          dst += width
        end
        buffer
      end

      private def validity_of(array : Arrow::ColumnArray, rows : Array(Int32), pool : Arrow::MemoryPool) : Arrow::ValidityBitmap?
        validity = array.validity
        builder = Arrow::ValidityBitmapBuilder.new(rows.size, pool: pool)
        begin
          rows.each { |row| builder.append(row >= 0 && (validity.nil? || validity.valid?(row))) }
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # Returns the offsets of the lists in `rows`, of which the block gives the range,
      # and the rows of their elements.
      private def pick_lists(array : Arrow::ColumnArray, rows : Array(Int32), pool : Arrow::MemoryPool, & : Int32 -> {Int32, Int32}) : {Arrow::AlignedBuffer, Array(Int32)}
        offsets = Arrow::AlignedBuffer.allocate((rows.size.to_i64 + 1) * sizeof(Int32), pool: pool, zero: false)
        begin
          starts = offsets.as_ptr(Int32)
          items = [] of Int32
          rows.each_with_index do |row, i|
            starts[i] = items.size
            next if row < 0 || array.null?(row)
            from, to = yield row
            while from < to
              items << from
              from += 1
            end
          end
          starts[rows.size] = items.size
          {offsets, items}
        rescue ex
          offsets.release
          raise ex
        end
      ensure
        Arrow.keep_alive(offsets)
      end

      # Returns the rows of all `arrays`, which have the same type, in one.
      def concat(arrays : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return Arrow::Kernels.concat_arrays(arrays, pool) if arrays.all? { |array| common?(array) }
        total = arrays.sum(0_i64, &.length)
        raise UnsupportedError.new("#{total} rows are too many for one array") if total > Int32::MAX
        length = total.to_i32
        first = arrays[0]
        if arrays.any? { |array| array.class != first.class } || first.is_a?(Arrow::RunEndEncodedArray) ||
           first.is_a?(Arrow::DictionaryArray) || first.is_a?(Arrow::ConstantArray)
          return concat_plain(arrays, pool)
        end

        case first
        when Arrow::FixedSizeBinaryArray
          values = join_cells(arrays, first.byte_width, length, pool, &.as(Arrow::FixedSizeBinaryArray).values_ptr)
          joined(arrays, pool, values) { |validity| Arrow::FixedSizeBinaryArray.new(values, length, validity, first.data_type) }
        when Arrow::Float16Array
          values = join_cells(arrays, 2, length, pool, &.as(Arrow::Float16Array).values_ptr.as(UInt8*))
          joined(arrays, pool, values) { |validity| Arrow::Float16Array.new(values, length, validity, first.data_type) }
        when Arrow::Int256Array
          values = join_cells(arrays, 32, length, pool, &.as(Arrow::Int256Array).values_ptr.as(UInt8*))
          joined(arrays, pool, values) { |validity| Arrow::Int256Array.new(values, length, validity, first.data_type) }
        when Arrow::StructArray
          build do |handles|
            children = Array(Arrow::ColumnArray).new(first.children.size) do |i|
              handles.add(concat(arrays.map(&.as(Arrow::StructArray).children[i]), pool)).as(Arrow::ColumnArray)
            end
            validity = handles.add(join_validity(arrays, pool))
            Arrow::StructArray.new(first.field_names, children, length, validity, first.data_type)
          end
        when Arrow::FixedSizeListArray
          build do |handles|
            parts = arrays.map do |array|
              list = array.as(Arrow::FixedSizeListArray)
              handles.add(list.values.slice(0, list.length * list.list_size)).as(Arrow::ColumnArray)
            end
            values = handles.add(concat(parts, pool))
            validity = handles.add(join_validity(arrays, pool))
            array = Arrow::FixedSizeListArray.new(values, first.list_size, length, validity, first.data_type)
            parts.each(&.release)
            array
          end
        else
          # Lists of any kind: gather the rows of the children one after the other.
          build do |handles|
            parts = arrays.map { |array| handles.add(pick(array, Array(Int32).new(array.length, &.itself), pool)).as(Arrow::ColumnArray) }
            result = concat_compact(parts, length, pool)
            parts.each(&.release)
            result
          end
        end
      end

      # Joins lists whose first element is the first of their child array.
      private def concat_compact(parts : Array(Arrow::ColumnArray), length : Int32, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        build do |handles|
          offsets = handles.add(Arrow::AlignedBuffer.allocate((length.to_i64 + 1) * sizeof(Int32), pool: pool, zero: false))
          starts = offsets.as_ptr(Int32)
          at = 0
          base = 0
          children = parts.map do |part|
            own, child = case part
                         when Arrow::ListArray     then {part.offsets_ptr, part.values}
                         when Arrow::MapArray      then {part.offsets_ptr, part.entries}
                         when Arrow::ListViewArray then {part.offsets_ptr, part.values}
                         else                           raise UnsupportedError.new("Arrays of #{part.data_type} cannot be joined")
                         end
            part.length.times do |i|
              starts[at] = base + own[i]
              at += 1
            end
            base += child.length # raises when there are too many
            child.as(Arrow::ColumnArray)
          end
          starts[length] = base
          values = handles.add(concat(children, pool))
          validity = handles.add(join_validity(parts, pool))
          type = parts[0].data_type
          case type.kind
          when .map?       then Arrow::MapArray.new(offsets, values.as(Arrow::StructArray), length, validity, 0, type)
          when .list_view? then views(offsets, values, length, validity, type, pool)
          else                  Arrow::ListArray.new(offsets, values, length, validity, 0, type)
          end
        end
      end

      # Joins arrays that lay out the same values in different ways.
      private def concat_plain(arrays : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ColumnArray
        build do |handles|
          parts = arrays.map { |array| handles.add(plain(array, pool)).as(Arrow::ColumnArray) }
          if parts.any? { |part| part.class != parts[0].class }
            raise TypeError.new("Arrays of #{arrays.map(&.data_type).uniq!.join(", ")} cannot be joined")
          end
          result = concat(parts, pool)
          parts.each(&.release)
          result
        end
      end

      # Returns `array` with one value per row, if it is of a kind that has fewer.
      def plain(array : Arrow::ColumnArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        case array
        when Arrow::ConstantArray      then values = pick(array.value, Array(Int32).new(array.length, 0), pool)
        when Arrow::DictionaryArray    then values = decode(array, pool)
        when Arrow::RunEndEncodedArray then values = expand(array, pool)
        else                                return array.retain
        end
        begin
          # Its values may be in another such array.
          plain(values, pool)
        ensure
          values.release
        end
      end

      private def expand(array : Arrow::RunEndEncodedArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        rows = array.value_indices(pool)
        begin
          take(array.values, rows, pool)
        ensure
          rows.release
        end
      end

      private def decode(array : Arrow::DictionaryArray, pool : Arrow::MemoryPool) : Arrow::ColumnArray
        return array.decode_utf8(pool) if array.values.is_a?(Arrow::Utf8ViewArray)
        pick(array.values, Array(Int32).new(array.length) { |i| array.null?(i) ? -1 : array.key_at(i) }, pool)
      end

      private def joined(
        arrays : Array(Arrow::ColumnArray),
        pool : Arrow::MemoryPool,
        values : Arrow::AlignedBuffer,
        & : Arrow::ValidityBitmap? -> Arrow::ColumnArray
      ) : Arrow::ColumnArray
        validity = nil
        begin
          validity = join_validity(arrays, pool)
          yield validity
        rescue ex
          validity.try(&.release)
          values.release
          raise ex
        end
      end

      private def join_cells(
        arrays : Array(Arrow::ColumnArray),
        width : Int32,
        length : Int32,
        pool : Arrow::MemoryPool,
        & : Arrow::ColumnArray -> UInt8*
      ) : Arrow::AlignedBuffer
        buffer = Arrow::AlignedBuffer.allocate(length.to_i64 * width, pool: pool, zero: false)
        dst = buffer.data_ptr
        arrays.each do |array|
          size = array.length.to_i64 * width
          dst.copy_from(yield(array), size)
          dst += size
        end
        buffer
      end

      private def join_validity(arrays : Array(Arrow::ColumnArray), pool : Arrow::MemoryPool) : Arrow::ValidityBitmap?
        return nil if arrays.all? { |array| array.null_count == 0 }
        builder = Arrow::ValidityBitmapBuilder.new(arrays.sum(&.length), pool: pool)
        begin
          arrays.each do |array|
            validity = array.validity
            validity ? builder.append_bitmap(validity) : builder.append_valid_run(array.length)
          end
          builder.finish
        rescue ex
          builder.release
          raise ex
        end
      end

      # Returns the selected rows of all `batches` in one. Its columns may have other
      # types than `schema` declares, but with the same values.
      def concat_batches(batches : Array(Arrow::RecordBatch), schema : Arrow::Schema, pool : Arrow::MemoryPool) : Arrow::RecordBatch
        if batches.all?(&.columns.all? { |column| common?(column) })
          return Arrow::Kernels.concat_batches(batches, schema, pool)
        end
        Arrow::Handles.collect do |handles|
          rows = batches.sum(&.row_count)
          columns = Array(Arrow::ColumnArray).new(schema.size) do |i|
            parts = batches.map do |batch|
              selection = batch.selection
              handles.add(selection ? take(batch[i], selection, pool) : batch[i].retain).as(Arrow::ColumnArray)
            end
            column = handles.add(concat(parts, pool)).as(Arrow::ColumnArray)
            parts.each(&.release)
            column
          end
          fields = schema.fields.map_with_index { |field, i| Arrow::Field.new(field.name, columns[i].data_type) }
          Arrow::RecordBatch.new(Arrow::Schema.new(fields), columns, rows)
        end
      end
    end
  end
end
