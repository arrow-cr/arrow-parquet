require "../arrow-parquet"
require "openssl"
require "random/secure"
require "crypto/subtle"
require "base64"
require "json"

module Arrow
  module Parquet
    # The ciphers of Parquet modular encryption.
    enum EncryptionCipher
      # AES-GCM for everything, which notices all changes to a file.
      AesGcmV1
      # AES-CTR for pages, which is somewhat faster, but changes to them go unnoticed.
      AesGcmCtrV1
    end

    # :nodoc:
    module ColumnPaths
      # Whether `path` names a leaf column or something that it is in.
      def self.within?(path : String, node : SchemaNode) : Bool
        {node.dotted_path, node.path.join('.')}.any? { |name| name == path || name.starts_with?("#{path}.") }
      end
    end

    # A key of 16, 24 or 32 bytes. `metadata` is stored next to what is encrypted with it,
    # for readers to find the key: its name, for instance, or an encrypted copy.
    #
    # ```
    # key = Arrow::Parquet::EncryptionKey.new(Random::Secure.random_bytes(16), "key-of-2024")
    # ```
    struct EncryptionKey
      getter key : Bytes
      getter metadata : Bytes?

      def initialize(@key : Bytes, metadata : Bytes | String | Nil = nil)
        unless @key.size.in?(16, 24, 32)
          raise ArgumentError.new("Parquet encryption keys have 16, 24 or 32 bytes, not #{@key.size}")
        end
        @metadata = metadata.try(&.to_slice)
      end

      # Does not show the key.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @key.size * 8 << " bits>"
      end

      # :ditto:
      def to_s(io : IO) : Nil
        inspect(io)
      end
    end

    # How to encrypt Parquet files, for `WriterOptions#encryption`. Many files can be written
    # with one of these, although fresh keys for each of them are safer. A key is refused
    # after it encrypted 2^32 parts of files, of which each page has two. That only counts
    # what this object did, so keys that others use as well need to be replaced before.
    #
    # All columns are encrypted with the key of the footer, unless `column_keys` has one for
    # them. These keys belong to columns, or nested ones with all they contain, as named by
    # `SchemaNode#dotted_path`. With `encrypt_other_columns: false`, columns that are not
    # among them stay readable for everybody.
    #
    # So does the schema, and where the columns are, with `plaintext_footer`. The footer is
    # only signed in that case. Even then, nobody without the key sees the statistics of an
    # encrypted column.
    #
    # An `aad_prefix` identifies the file: reading takes the same one, so that nobody can
    # pass off one file as another. With `store_aad_prefix: false`, readers have to know it.
    #
    # Programs disagree about data pages of version 2, which are not the default. The ones
    # that this writes are for Arrow C++ and PyArrow. With `encrypt_levels: false`, they are
    # for parquet-java and Spark instead: these leave the levels, which say where nulls are
    # and where lists end, readable and without protection against changes. Reading works
    # for both, and everybody reads encrypted pages of version 1.
    #
    # ```
    # require "arrow-parquet/encryption"
    #
    # encryption = Arrow::Parquet::FileEncryption.new(
    #   footer_key: Arrow::Parquet::EncryptionKey.new(footer_key, "footer"),
    #   column_keys: {"salary" => Arrow::Parquet::EncryptionKey.new(salary_key, "hr")},
    # )
    # options = Arrow::Parquet::WriterOptions.new(encryption: encryption)
    # Arrow::Parquet::Writer.write_batches([batch], schema, io, pool, options)
    # ```
    #
    # DuckDB needs another form of files, which `FileEncryption.duckdb` is for.
    class FileEncryption < Encryption
      getter footer_key : EncryptionKey
      getter column_keys : Hash(String, EncryptionKey)
      getter cipher : EncryptionCipher
      getter aad_prefix : Bytes?
      getter? plaintext_footer : Bool
      getter? store_aad_prefix : Bool
      getter? encrypt_other_columns : Bool
      getter? encrypt_levels : Bool
      # Whether files get the form that `FileEncryption.duckdb` is about.
      getter? duckdb = false

      @uses : Hash(Bytes, KeyUses)

      def initialize(
        footer_key : EncryptionKey | Bytes,
        column_keys : Hash(String, EncryptionKey) | Hash(String, Bytes) = {} of String => EncryptionKey,
        @cipher : EncryptionCipher = EncryptionCipher::AesGcmV1,
        @plaintext_footer : Bool = false,
        aad_prefix : Bytes | String | Nil = nil,
        @store_aad_prefix : Bool = true,
        @encrypt_other_columns : Bool = true,
        @encrypt_levels : Bool = true,
      )
        @footer_key = footer_key.is_a?(Bytes) ? EncryptionKey.new(footer_key) : footer_key
        @column_keys = column_keys.to_h { |path, key| {path, key.is_a?(Bytes) ? EncryptionKey.new(key) : key} }
        @aad_prefix = aad_prefix.try(&.to_slice)
        @uses = {@footer_key.key => KeyUses.new}
        @column_keys.each_value { |key| @uses[key.key] ||= KeyUses.new }
      end

      # Returns how to encrypt files such that DuckDB can read them, which only knows one key
      # for all of a file, and no additional authenticated data. DuckDB writes files of the
      # same form. Changes to parts of such a file are noticed, but not if somebody swaps two
      # parts, also with those of another file that has the same key, so give each file a key
      # of its own. Arrow C++, PyArrow and Spark cannot read these files.
      #
      # DuckDB 2.0 can neither read encrypted Bloom filters nor several data pages after a
      # dictionary, so such files get no Bloom filters, and columns with a dictionary have
      # one data page for each row group.
      #
      # ```
      # options = Arrow::Parquet::WriterOptions.new(encryption: Arrow::Parquet::FileEncryption.duckdb(key))
      # ```
      def self.duckdb(key : EncryptionKey | Bytes) : FileEncryption
        encryption = new(key)
        encryption.duckdb = true
        encryption
      end

      protected setter duckdb

      # :nodoc:
      def start(tree : SchemaTree) : FileCipher
        keys = {} of Int32 => {String, EncryptionKey}
        @column_keys.each do |path, key|
          found = tree.leaves.select { |leaf| ColumnPaths.within?(path, leaf) }
          raise SchemaError.new("There is no column #{path.inspect} to encrypt") if found.empty?
          # The key of a part of a column comes before that of the whole one.
          found.each do |leaf|
            other = keys[leaf.leaf_index]?
            keys[leaf.leaf_index] = {path, key} unless other && other[0].size > path.size
          end
        end
        infos = {} of Int32 => ColumnKeyInfo
        tree.leaves.each do |leaf|
          if found = keys[leaf.leaf_index]?
            infos[leaf.leaf_index] = ColumnKeyInfo.new(leaf.path, found[1].metadata)
          elsif encrypt_other_columns?
            infos[leaf.leaf_index] = ColumnKeyInfo.new(nil, nil)
          end
        end
        algorithm = EncryptionAlgorithm.new(
          @cipher.aes_gcm_ctr_v1?, duckdb? ? nil : Random::Secure.random_bytes(8), store_aad_prefix? ? @aad_prefix : nil, !@aad_prefix.nil? && !store_aad_prefix?)
        footer_key = @footer_key.key
        AesFileCipher.new(algorithm, @aad_prefix, footer_key, @footer_key.metadata, plaintext_footer?, infos, ->(node : SchemaNode, _info : ColumnKeyInfo) {
          (keys[node.leaf_index]?.try(&.[1].key) || footer_key).as(Bytes?)
        }, @uses, !encrypt_levels?)
      end

      # Does not show any keys.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << ' ' << @cipher << '>'
      end

      # :ditto:
      def to_s(io : IO) : Nil
        inspect(io)
      end
    end

    # Keys to read encrypted Parquet files with, for `Reader.read_metadata`.
    #
    # A key can be given directly. Otherwise, the block is called with the metadata that the
    # writer stored for a key, and returns that key, or `nil` if it is not available. Columns
    # without a key cannot be read, but do not keep others from being read.
    #
    # A file that is not encrypted, or whose signature is wrong, raises `Arrow::Error`,
    # as somebody might have put it in place of the right one.
    #
    # ```
    # require "arrow-parquet/encryption"
    #
    # decryption = Arrow::Parquet::FileDecryption.new { |metadata| keys[String.new(metadata)]? }
    # meta = Arrow::Parquet::Reader.read_metadata(io, decryption)
    # batches = Arrow::Parquet::Reader.read_all(io, metadata: meta)
    # ```
    class FileDecryption < Decryption
      # Returns the key that some metadata stands for.
      alias KeyRetriever = Proc(Bytes, Bytes?)

      getter? check_footer : Bool
      getter? allow_plaintext_files : Bool

      @footer_key : Bytes?
      @column_keys : Hash(String, Bytes)
      @aad_prefix : Bytes?
      @retriever : KeyRetriever?

      def initialize(
        @footer_key : Bytes? = nil,
        @column_keys : Hash(String, Bytes) = {} of String => Bytes,
        aad_prefix : Bytes | String | Nil = nil,
        @check_footer : Bool = true,
        @allow_plaintext_files : Bool = false,
        @retriever : KeyRetriever? = nil,
      )
        @aad_prefix = aad_prefix.try(&.to_slice)
        @footer_key.try { |key| EncryptionKey.new(key) }
        @column_keys.each_value { |key| EncryptionKey.new(key) }
      end

      # :ditto:
      def self.new(
        footer_key : Bytes? = nil,
        column_keys : Hash(String, Bytes) = {} of String => Bytes,
        aad_prefix : Bytes | String | Nil = nil,
        check_footer : Bool = true,
        allow_plaintext_files : Bool = false,
        &retriever : Bytes -> Bytes?
      ) : FileDecryption
        new(footer_key, column_keys, aad_prefix, check_footer, allow_plaintext_files, retriever)
      end

      # :nodoc:
      def start(algorithm : EncryptionAlgorithm, key_metadata : Bytes?) : FileCipher
        found = {} of Bytes => Bytes?
        footer_key = @footer_key || retrieve(key_metadata, found)
        no_infos = {} of Int32 => ColumnKeyInfo
        AesFileCipher.new(algorithm, prefix_for(algorithm), footer_key, key_metadata, false, no_infos, ->(node : SchemaNode, info : ColumnKeyInfo) {
          info.path ? column_key(node) || retrieve(info.key_metadata, found) : footer_key
        })
      end

      private def prefix_for(algorithm : EncryptionAlgorithm) : Bytes?
        given, stored = @aad_prefix, algorithm.aad_prefix
        if algorithm.supply_aad_prefix && given.nil?
          raise Error.new("Parquet file was encrypted with an AAD prefix that is not in the file; give it to FileDecryption")
        elsif given && stored && given != stored
          raise Error.new("Parquet file has another AAD prefix than expected")
        elsif given && stored.nil? && !algorithm.supply_aad_prefix
          raise Error.new("Parquet file was encrypted without the expected AAD prefix")
        end
        given || stored
      end

      private def column_key(node : SchemaNode) : Bytes?
        name = @column_keys.each_key.select { |path| ColumnPaths.within?(path, node) }.max_by?(&.size)
        name.try { |path| @column_keys[path] }
      end

      private def retrieve(metadata : Bytes?, found : Hash(Bytes, Bytes?)) : Bytes?
        retriever = @retriever || return nil
        return nil unless metadata
        return found[metadata] if found.has_key?(metadata)
        key = retriever.call(metadata)
        raise Error.new("Parquet encryption keys have 16, 24 or 32 bytes, not #{key.size}") if key && !key.size.in?(16, 24, 32)
        found[metadata] = key
      end

      # Does not show any keys.
      def inspect(io : IO) : Nil
        io << "#<" << self.class << '>'
      end

      # :ditto:
      def to_s(io : IO) : Nil
        inspect(io)
      end
    end
  end
end

require "../arrow/parquet/aes_cipher"
require "../arrow/parquet/key_material"
