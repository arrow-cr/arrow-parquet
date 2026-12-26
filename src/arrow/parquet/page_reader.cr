require "./crc32"
require "./metadata"

module Arrow
  module Parquet
    # Reads the pages of one column chunk. All memory comes from the pool, so its
    # limit also holds for crafted files that claim large pages.
    #
    # :nodoc:
    class PageReader
      # Bytes to read at once when all pages of a chunk are wanted.
      ALL_PAGES = 4 * 1024 * 1024
      # Bytes to read at first to get a page header.
      ONE_HEADER = 1024

      # The page that `#decompress` returned last, if it is in a buffer of its own.
      @page : Arrow::AlignedBuffer? = nil
      # The part of the file in `@raw`, unless the file is in memory anyway.
      @raw : Arrow::AlignedBuffer? = nil
      @raw_start = 0_i64
      @raw_size = 0
      @position = 0_i64
      @in_memory : Bool
      @end : Int64

      # How many bytes from the start of a page on to read at once. More than one page
      # may need is only useful if the ones after it are also wanted.
      property read_ahead = ONE_HEADER

      # Decrypted pages, unless they are in `@page`.
      @plain : Arrow::AlignedBuffer? = nil
      @cipher : PartCipher?
      # Where the dictionary page is, or -1.
      @dictionary_position : Int64

      # Number of the next data page in the column chunk, which encrypted pages depend on.
      # Anything that goes to another data page than the first has to set it.
      property page_number = 0

      # Where the header read last starts.
      getter header_position = 0_i64

      getter chunk : ColumnChunkMeta
      getter pool : Arrow::MemoryPool

      def initialize(@io : IO, @chunk : ColumnChunkMeta, @pool : Arrow::MemoryPool, @scratch : Reader::Scratch)
        @chunk.check_key
        @in_memory = @io.is_a?(IO::Memory) || @io.responds_to?(:slice_at)
        first = @chunk.data_page_offset
        if (dictionary = @chunk.dictionary_page_offset) && 0 < dictionary < first
          first = dictionary
        end
        @end = first &+ @chunk.total_compressed_size
        @dictionary_position = first < @chunk.data_page_offset ? first : -1_i64
        @cipher = @chunk.cipher.try(&.start)
      end

      def column : String
        @chunk.path_in_schema.join('.').inspect
      end

      def seek(offset : Int64) : Nil
        raise Error.new("Invalid Parquet page offset #{offset} in column #{column}") if offset < 0
        @page_number = 0 if offset == @chunk.data_page_offset
        @in_memory ? @io.seek(offset, IO::Seek::Set) : (@position = offset)
      end

      def position : Int64
        @in_memory ? @io.pos.to_i64 : @position
      end

      def skip_page(header : PageHeader) : Nil
        seek(position + header.compressed_page_size)
      end

      # Reads the header of the next page and checks the sizes in it. `remaining` is
      # the number of values that data pages may still have.
      def read_header(remaining : Int64) : PageHeader
        @header_position = position
        header = if cipher = @cipher
                   read_encrypted_header(cipher)
                 else
                   @in_memory ? PageHeader.read_thrift(Thrift::Reader.new(@io)) : read_ahead_header
                 end
        levels = header.definition_levels_byte_length.to_i64 + header.repetition_levels_byte_length
        if header.num_values < 0 || header.compressed_page_size < 0 || header.uncompressed_page_size < 0 ||
           header.definition_levels_byte_length < 0 || header.repetition_levels_byte_length < 0 ||
           levels > Math.min(header.compressed_page_size, header.uncompressed_page_size)
          raise Error.new("Invalid Parquet page header in column #{column}")
        end
        if header.num_values > remaining && (header.page_type.data_page? || header.page_type.data_page_v2?)
          raise Error.new("Parquet page of #{header.num_values} values exceeds the #{remaining} left in column #{column}")
        end
        @page_number += 1 if header.page_type.data_page? || header.page_type.data_page_v2?
        header
      end

      # Larger headers than this make no sense.
      MAX_ENCRYPTED_HEADER = 64 * 1024 * 1024

      private def read_encrypted_header(cipher : PartCipher) : PageHeader
        size = IO::ByteFormat::LittleEndian.decode(Int32, read_bytes(4))
        raise Error.new("Invalid size of an encrypted Parquet page header: #{size}") unless 0 <= size <= MAX_ENCRYPTED_HEADER
        start = @header_position
        seek_back(start)
        sealed = read_bytes(size + 4)
        plain = Bytes.new(cipher.plain_size(:data_page_header, sealed.size))
        if start == @dictionary_position
          cipher.open(:dictionary_page_header, 0, sealed, plain)
        else
          begin
            cipher.open(:data_page_header, @page_number, sealed, plain)
          rescue ex : Arrow::Error
            raise ex unless start == @chunk.data_page_offset
            # Some writers do not say that the first page is a dictionary.
            cipher.open(:dictionary_page_header, 0, sealed, plain)
            @dictionary_position = start
          end
        end
        header = PageHeader.read_thrift(Thrift::Reader.new(IO::Memory.new(plain, writable: false)))
        header.compressed_page_size += cipher.unstated_bytes
        header
      end

      private def seek_back(offset : Int64) : Nil
        @in_memory ? @io.seek(offset, IO::Seek::Set) : (@position = offset)
      end

      private def read_ahead_header : PageHeader
        size = ONE_HEADER
        loop do
          bytes = window(size, exact: false)
          io = IO::Memory.new(bytes, writable: false)
          begin
            header = PageHeader.read_thrift(Thrift::Reader.new(io))
            @position += io.pos
            return header
          rescue ex : IO::EOFError | Arrow::Error
            # The header may just be longer.
            raise ex if bytes.size < size || size > Thrift::Reader::MAX_BINARY_BYTES
            size *= 4
          end
        end
      end

      # Returns the next `size` bytes of the file, or fewer at its end if not `exact`.
      private def window(size : Int32, exact : Bool) : Bytes
        kept = 0
        skipped = @position - @raw_start
        if (raw = @raw) && 0 <= skipped < @raw_size
          kept = @raw_size - skipped.to_i32
          return raw.to_slice[skipped.to_i32, size] if kept >= size
        end

        wanted = Math.max(size.to_i64, Math.min(@read_ahead.to_i64, @end &- @position)).to_i32
        if raw.nil? || raw.byte_length < wanted
          grown = Arrow::AlignedBuffer.allocate(wanted.to_i64, pool: @pool, zero: false)
          raw.data_ptr.+(skipped.to_i32).copy_to(grown.data_ptr, kept) if raw && kept > 0
          raw.try(&.release)
          @raw = raw = grown
        elsif kept > 0
          raw.data_ptr.move_from(raw.data_ptr + skipped.to_i32, kept)
        end
        @raw_start = @position
        @raw_size = kept
        @io.seek(@position + kept, IO::Seek::Set)
        while @raw_size < wanted
          count = @io.read(raw.to_slice[@raw_size, wanted - @raw_size])
          break if count == 0
          @raw_size += count
        end
        raise IO::EOFError.new if exact && @raw_size < size
        raw.to_slice[0, Math.min(size, @raw_size)]
      ensure
        Arrow.keep_alive(self)
      end

      # Reads the page as stored, and checks it if the writer added a checksum. The
      # result is only valid until the next call.
      def read_body(header : PageHeader) : Bytes
        body = read_bytes(header.compressed_page_size)
        if (expected = header.crc) && Crc32.update(body) != expected
          raise Error.new("Parquet page is damaged in column #{column}: its checksum does not match")
        end
        cipher = @cipher
        cipher ? decrypt(cipher, header, body) : body
      end

      private def decrypt(cipher : PartCipher, header : PageHeader, body : Bytes) : Bytes
        part = header.page_type.dictionary_page? ? EncryptedPart::DictionaryPage : EncryptedPart::DataPage
        levels = plaintext_levels(header, body)
        return decrypt(cipher, part, body, 0) if levels == 0
        begin
          decrypt(cipher, part, body, levels)
        rescue ex : Arrow::Error
          # The size was not one, but looked like it.
          raise ex unless sealed_size?(body)
          decrypt(cipher, part, body, 0)
        end
      end

      # Returns how many bytes of levels are in front of the encrypted part of `body`.
      # There are none in pages of version 2 of Arrow C++, but parquet-java only encrypts
      # the values in them. The size that encrypted parts start with tells them apart.
      private def plaintext_levels(header : PageHeader, body : Bytes) : Int32
        return 0 unless header.page_type.data_page_v2?
        levels = header.definition_levels_byte_length + header.repetition_levels_byte_length
        levels <= body.size && sealed_size?(body + levels) ? levels : 0
      end

      # Whether `sealed` starts with its size.
      private def sealed_size?(sealed : Bytes) : Bool
        sealed.size >= 4 && IO::ByteFormat::LittleEndian.decode(Int32, sealed) == sealed.size - 4
      end

      # Decrypts what comes after the first `levels` bytes of `body`, and keeps these.
      private def decrypt(cipher : PartCipher, part : EncryptedPart, body : Bytes, levels : Int32) : Bytes
        size = levels + cipher.plain_size(part, body.size - levels)
        # Without compression, this may already be what an array keeps.
        buffer = if @chunk.codec.uncompressed?
                   @page = roomy(@page, size)
                 else
                   @plain = roomy(@plain, size)
                 end
        plain = buffer.to_slice[0, size]
        body[0, levels].copy_to(plain)
        cipher.open(part, Math.max(@page_number - 1, 0), body + levels, plain + levels)
        plain
      end

      # Returns `buffer` if it has room for `size` bytes, or another one instead of it.
      private def roomy(buffer : Arrow::AlignedBuffer?, size : Int32) : Arrow::AlignedBuffer
        return buffer if buffer && buffer.byte_length >= size
        buffer.try(&.release)
        Arrow::AlignedBuffer.allocate(size.to_i64, pool: @pool, zero: false)
      end

      private def read_bytes(size : Int32) : Bytes
        return Bytes.empty if size == 0
        io = @io
        if io.is_a?(IO::Memory)
          pos = io.pos
          raise IO::EOFError.new if size > io.bytesize - pos
          io.pos = pos + size
          return Bytes.new(io.buffer + pos, size)
        elsif io.responds_to?(:slice_at)
          pos = io.pos.to_i64
          bytes = io.slice_at(pos, size)
          io.pos = pos + size
          return bytes
        end
        bytes = window(size, exact: true)
        @position += size
        bytes
      end

      # Decompresses `bytes` to `size` bytes, into `dst` if given. Otherwise the
      # result is only valid until the next call, unless `#take_page` is used.
      def decompress(bytes : Bytes, size : Int32, dst : Bytes? = nil) : Bytes
        unless dst
          return bytes if @chunk.codec.uncompressed?
          return Bytes.empty if size == 0
          page = @page
          if page.nil? || page.byte_length < size
            page.try(&.release)
            @page = nil
            page = @page = Arrow::AlignedBuffer.allocate(size.to_i64, pool: @pool, zero: false)
          end
          dst = page.to_slice[0, size]
        end
        @scratch.decompress_into(bytes, @chunk.codec, dst)
        dst
      end

      # Hands over the buffer that `bytes` is in, if it is in one, together with its
      # position there.
      def take_page(bytes : Bytes) : {Arrow::AlignedBuffer, Int32}?
        page = @page || return nil
        offset = bytes.to_unsafe - page.data_ptr
        return nil unless 0 <= offset < page.byte_length
        @page = nil
        {page, offset.to_i32}
      end

      def release : Nil
        @page.try(&.release)
        @raw.try(&.release)
        @plain.try(&.release)
        @page = @raw = @plain = nil
        @cipher.try(&.close)
        @cipher = nil
      end
    end
  end
end
