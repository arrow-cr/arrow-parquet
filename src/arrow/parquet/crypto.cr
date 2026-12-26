require "./thrift"

module Arrow
  module Parquet
    # What a file says about how it is encrypted (`parquet.thrift` `union EncryptionAlgorithm`).
    # Files of DuckDB have no `aad_file_unique`, and nothing that keeps their parts in place.
    record EncryptionAlgorithm, pages_with_ctr : Bool, aad_file_unique : Bytes?, aad_prefix : Bytes? = nil, supply_aad_prefix : Bool = false do
      # :nodoc:
      # Whether the file is in the form of DuckDB, which has none of what authenticates the
      # place of a part. Such files do not say which columns are encrypted, as all are, and
      # the sizes in page headers leave out what encryption adds.
      def duckdb? : Bool
        aad_file_unique.nil? && aad_prefix.nil? && !supply_aad_prefix
      end

      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        w.write_struct_field_begin(pages_with_ctr ? 2_i16 : 1_i16)
        aad_prefix.try { |prefix| w.write_binary_field(1_i16, prefix) }
        aad_file_unique.try { |unique| w.write_binary_field(2_i16, unique) }
        w.write_bool_field(3_i16, true) if supply_aad_prefix
        w.write_struct_end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : EncryptionAlgorithm
        ctr : Bool? = nil
        prefix : Bytes? = nil
        unique : Bytes? = nil
        supply = false
        r.read_struct do |kind, kind_type|
          next r.skip(kind_type) unless kind == 1 || kind == 2
          ctr = kind == 2
          r.read_struct do |fid, wt|
            case fid
            when 1 then prefix = r.read_binary
            when 2 then unique = r.read_binary
            when 3 then supply = wt == Thrift::BOOLEAN_TRUE
            else        r.skip(wt)
            end
          end
        end
        raise UnsupportedError.new("Parquet file is encrypted with an unknown algorithm") if ctr.nil?
        new(ctr, unique, prefix, supply)
      end
    end

    # Which key a column is encrypted with (`parquet.thrift` `union ColumnCryptoMetaData`).
    # That is the one of the footer if there is no `path`.
    record ColumnKeyInfo, path : Array(String)?, key_metadata : Bytes? do
      # :nodoc:
      def write_thrift(w : Thrift::Writer) : Nil
        w.write_struct_begin
        if names = path
          w.write_struct_field_begin(2_i16)
          w.write_list_field_begin(1_i16, Thrift::BINARY, names.size)
          names.each { |name| w.write_string_value(name) }
          key_metadata.try { |metadata| w.write_binary_field(2_i16, metadata) }
        else
          w.write_struct_field_begin(1_i16)
        end
        w.write_struct_end
        w.write_struct_end
      end

      # :nodoc:
      def self.read_thrift(r : Thrift::Reader) : ColumnKeyInfo
        path : Array(String)? = nil
        metadata : Bytes? = nil
        r.read_struct do |kind, kind_type|
          next r.skip(kind_type) unless kind == 2
          names = [] of String
          r.read_struct do |fid, wt|
            case fid
            when 1
              _, size = r.read_list_header
              size.times { names << r.read_string }
            when 2 then metadata = r.read_binary
            else        r.skip(wt)
            end
          end
          path = names
        end
        new(path, metadata)
      end
    end

    # The parts of a file that are encrypted one by one. The value is the one that takes
    # part in their authentication.
    #
    # :nodoc:
    enum EncryptedPart : UInt8
      Footer               = 0
      ColumnMetaData       = 1
      DataPage             = 2
      DictionaryPage       = 3
      DataPageHeader       = 4
      DictionaryPageHeader = 5
      ColumnIndex          = 6
      OffsetIndex          = 7
      BloomFilterHeader    = 8
      BloomFilterBitset    = 9

      # Whether this is the body of a page, for which files can use another cipher.
      def page? : Bool
        data_page? || dictionary_page?
      end
    end

    # Keys to write encrypted files with. The implementation, `FileEncryption`, comes with
    # `require "arrow-parquet/encryption"`.
    abstract class Encryption
      # :nodoc:
      # Prepares to write a file with the columns of `tree`.
      abstract def start(tree : SchemaTree) : FileCipher
    end

    # Keys to read encrypted files with. The implementation, `FileDecryption`, comes with
    # `require "arrow-parquet/encryption"`.
    abstract class Decryption
      # :nodoc:
      # Prepares to read a file of which the footer key is described by `key_metadata`.
      abstract def start(algorithm : EncryptionAlgorithm, key_metadata : Bytes?) : FileCipher

      # Whether files that are not encrypted may be read too.
      abstract def allow_plaintext_files? : Bool

      # Whether to check the signature of footers that are not encrypted.
      abstract def check_footer? : Bool
    end

    # The keys of one file. It never changes, so that threads can share it.
    #
    # :nodoc:
    abstract class FileCipher
      # Bytes of the signature of a footer that is not encrypted.
      SIGNATURE_BYTES = 28

      abstract def algorithm : EncryptionAlgorithm
      abstract def plaintext_footer? : Bool
      # What helps readers to find the key of the footer.
      abstract def footer_key_metadata : Bytes?
      abstract def seal_footer(plain : Bytes) : Bytes
      abstract def open_footer(sealed : Bytes) : Bytes
      abstract def sign_footer(plain : Bytes) : Bytes
      # Raises `Arrow::Error` if somebody without the key changed the footer.
      abstract def check_footer(plain : Bytes, signature : Bytes) : Nil
      # Returns the key of a column, or `nil` if it is not known.
      abstract def column(row_group : Int32, node : SchemaNode, info : ColumnKeyInfo) : ColumnCipher?
      # Returns which key to encrypt a column with, or `nil` for none.
      abstract def key_info(node : SchemaNode) : ColumnKeyInfo?

      # Whether pages of version 2 keep their levels as they are when written.
      def plaintext_levels? : Bool
        false
      end
    end

    # The key of one column chunk. It never changes, so that threads can share it.
    #
    # :nodoc:
    abstract class ColumnCipher
      abstract def plaintext_footer? : Bool
      # Returns what encrypts and decrypts, for a single thread.
      abstract def start : PartCipher

      # Encrypts a part of which a column chunk has only one.
      def seal(part : EncryptedPart, plain : Bytes) : Bytes
        cipher = start
        begin
          cipher.seal(part, 0, plain)
        ensure
          cipher.close
        end
      end

      # Undoes `#seal`.
      def open(part : EncryptedPart, sealed : Bytes) : Bytes
        cipher = start
        begin
          plain = Bytes.new(cipher.plain_size(part, sealed.size))
          cipher.open(part, 0, sealed, plain)
          plain
        ensure
          cipher.close
        end
      end
    end

    # Encrypts and decrypts parts of a column chunk. Encrypted parts start with their size,
    # which takes 4 bytes.
    #
    # :nodoc:
    abstract class PartCipher
      # Encrypts `levels` followed by `values`. The result is only valid until the next call
      # for a page, or for anything else than a page if this is not one either.
      abstract def seal(part : EncryptedPart, page : Int32, levels : Bytes, values : Bytes = Bytes.empty) : Bytes
      # Decrypts `sealed` to all of `plain`. Raises `Arrow::Error` if that is not what
      # somebody with the key wrote at this place.
      abstract def open(part : EncryptedPart, page : Int32, sealed : Bytes, plain : Bytes) : Nil
      # Returns the size of what an encrypted part of `size` bytes contains.
      abstract def plain_size(part : EncryptedPart, size : Int32) : Int32
      # Returns how much larger pages are than their headers say.
      abstract def unstated_bytes : Int32
      abstract def close : Nil
    end
  end
end
