require "openssl/lib_crypto"

lib LibCrypto
  fun err_clear_error = ERR_clear_error
end

module Arrow
  module Parquet
    # Counts what one key encrypted. With random nonces, that must not happen more than
    # 2^32 times (NIST SP 800-38D, section 8.3), as two of them would soon be the same.
    #
    # :nodoc:
    class KeyUses
      MAX = 1_i64 << 32

      def initialize(used : Int64 = 0_i64)
        @used = Atomic(Int64).new(used)
      end

      # Raises if the key was used too often to encrypt anything else.
      def count : Nil
        return if @used.add(1_i64, :relaxed) < MAX
        @used.sub(1_i64, :relaxed)
        raise Error.new("A Parquet encryption key was used #{MAX} times, which is as often as is safe; use another one")
      end
    end

    # AES of OpenSSL, for a single key and thread.
    #
    # :nodoc:
    class AesContext
      NONCE_BYTES = 12
      TAG_BYTES   = 16

      @gcm : LibCrypto::EVP_CIPHER_CTX
      @ctr : LibCrypto::EVP_CIPHER_CTX

      def initialize(@key : Bytes)
        @gcm = LibCrypto::EVP_CIPHER_CTX.null
        @ctr = LibCrypto::EVP_CIPHER_CTX.null
      end

      def finalize
        close
      end

      def close : Nil
        LibCrypto.evp_cipher_ctx_free(@gcm) unless @gcm.null?
        LibCrypto.evp_cipher_ctx_free(@ctr) unless @ctr.null?
        @gcm = @ctr = LibCrypto::EVP_CIPHER_CTX.null
      end

      # Encrypts `parts` one after the other to `target`, and writes what authenticates them
      # and `aad` to `tag`.
      def seal(nonce : Bytes, aad : Bytes, parts : Tuple, target : UInt8*, tag : Bytes) : Nil
        context = gcm(nonce, 1)
        update(context, Pointer(UInt8).null, aad)
        parts.each do |part|
          update(context, target, part)
          target += part.size
        end
        check(LibCrypto.evp_cipherfinal_ex(context, target, out _))
        check(LibCrypto.evp_cipher_ctx_ctrl(context, LibCrypto::EVP_CTRL_GCM_GET_TAG, TAG_BYTES, tag.to_unsafe.as(Void*)))
      ensure
        Arrow.keep_alive(self)
      end

      # Decrypts `sealed` to `target`. Returns `false` if it, `aad` or `tag` changed, and
      # leaves nothing of it in `target` then.
      def open(nonce : Bytes, aad : Bytes, sealed : Bytes, tag : Bytes, target : UInt8*) : Bool
        context = gcm(nonce, 0)
        update(context, Pointer(UInt8).null, aad)
        update(context, target, sealed)
        check(LibCrypto.evp_cipher_ctx_ctrl(context, LibCrypto::EVP_CTRL_GCM_SET_TAG, TAG_BYTES, tag.to_unsafe.as(Void*)))
        return true if LibCrypto.evp_cipherfinal_ex(context, target + sealed.size, out _) == 1
        LibCrypto.err_clear_error
        target.clear(sealed.size)
        false
      ensure
        Arrow.keep_alive(self)
      end

      # Encrypts or decrypts `parts` in counter mode.
      def count(nonce : Bytes, parts : Tuple, target : UInt8*) : Nil
        start = StaticArray(UInt8, 16).new(0_u8)
        nonce.copy_to(start.to_slice)
        start[15] = 1_u8
        context = @ctr
        if context.null?
          context = @ctr = create
          check(LibCrypto.evp_cipherinit_ex(context, cipher("ctr"), nil, @key, start, 1))
        else
          check(LibCrypto.evp_cipherinit_ex(context, nil, nil, nil, start, 1))
        end
        parts.each do |part|
          update(context, target, part)
          target += part.size
        end
      ensure
        Arrow.keep_alive(self)
      end

      private def gcm(nonce : Bytes, encrypt : Int32) : LibCrypto::EVP_CIPHER_CTX
        context = @gcm
        if context.null?
          context = @gcm = create
          check(LibCrypto.evp_cipherinit_ex(context, cipher("gcm"), nil, @key, nonce, encrypt))
        else
          check(LibCrypto.evp_cipherinit_ex(context, nil, nil, nil, nonce, encrypt))
        end
        context
      end

      private def create : LibCrypto::EVP_CIPHER_CTX
        context = LibCrypto.evp_cipher_ctx_new
        raise Error.new("OpenSSL has no memory for a cipher") if context.null?
        context
      end

      private def cipher(mode : String) : LibCrypto::EVP_CIPHER
        cipher = LibCrypto.evp_get_cipherbyname("aes-#{@key.size * 8}-#{mode}")
        raise UnsupportedError.new("OpenSSL does not have AES-#{@key.size * 8} in #{mode.upcase} mode") if cipher.null?
        cipher
      end

      private def update(context : LibCrypto::EVP_CIPHER_CTX, target : UInt8*, part : Bytes) : Nil
        return if part.empty?
        check(LibCrypto.evp_cipherupdate(context, target, out _, part, part.size))
      end

      private def check(result : Int32) : Nil
        return if result == 1
        LibCrypto.err_clear_error
        raise Error.new("OpenSSL failed to encrypt or decrypt Parquet data")
      end
    end

    # The keys of a file, see `FileCipher`.
    #
    # :nodoc:
    class AesFileCipher < FileCipher
      getter algorithm : EncryptionAlgorithm
      getter footer_key_metadata : Bytes?
      getter? plaintext_footer : Bool
      getter? plaintext_levels : Bool

      @file_aad : Bytes?

      # `infos` has the columns to encrypt, and `keys` returns the key of a column. `uses`
      # has the counters of the keys, if any of them encrypts.
      def initialize(
        @algorithm : EncryptionAlgorithm,
        aad_prefix : Bytes?,
        @footer_key : Bytes?,
        @footer_key_metadata : Bytes?,
        @plaintext_footer : Bool,
        @infos : Hash(Int32, ColumnKeyInfo),
        @keys : SchemaNode, ColumnKeyInfo -> Bytes?,
        @uses : Hash(Bytes, KeyUses)? = nil,
        @plaintext_levels : Bool = false,
      )
        unique = @algorithm.aad_file_unique
        @file_aad = unique || aad_prefix ? (aad_prefix || Bytes.empty) + (unique || Bytes.empty) : nil
      end

      def key_info(node : SchemaNode) : ColumnKeyInfo?
        @infos[node.leaf_index]?
      end

      def column(row_group : Int32, node : SchemaNode, info : ColumnKeyInfo) : ColumnCipher?
        key = @keys.call(node, info) || return nil
        AesColumnCipher.new(key, @file_aad, row_group, node.leaf_index, @algorithm.pages_with_ctr, plaintext_footer?, @uses.try(&.[key]?))
      end

      def seal_footer(plain : Bytes) : Bytes
        with_footer(&.seal(:footer, 0, plain))
      end

      def open_footer(sealed : Bytes) : Bytes
        with_footer do |cipher|
          plain = Bytes.new(cipher.plain_size(:footer, sealed.size))
          cipher.open(:footer, 0, sealed, plain)
          plain
        end
      end

      def sign_footer(plain : Bytes) : Bytes
        with_footer do |cipher|
          cipher.count_use
          cipher.sign(plain, Random::Secure.random_bytes(AesContext::NONCE_BYTES))
        end
      end

      def check_footer(plain : Bytes, signature : Bytes) : Nil
        same = signature.size == SIGNATURE_BYTES && with_footer do |cipher|
          Crypto::Subtle.constant_time_compare(cipher.sign(plain, signature[0, AesContext::NONCE_BYTES]), signature)
        end
        raise Error.new("Parquet footer does not match its signature: it was changed, or the key is wrong") unless same
      end

      private def with_footer(& : AesPartCipher -> T) : T forall T
        key = @footer_key
        raise Error.new("The key of the footer of a Parquet file is not known") unless key
        cipher = AesPartCipher.new(key, @file_aad, 0, 0, @algorithm.pages_with_ctr, @uses.try(&.[key]?))
        begin
          yield cipher
        ensure
          cipher.close
        end
      end

      # Does not show any keys.
      def inspect(io : IO) : Nil
        to_s(io)
      end
    end

    # The key of a column chunk, see `ColumnCipher`.
    #
    # :nodoc:
    class AesColumnCipher < ColumnCipher
      getter? plaintext_footer : Bool

      def initialize(@key : Bytes, @file_aad : Bytes?, @row_group : Int32, @column : Int32, @ctr : Bool, @plaintext_footer : Bool, @uses : KeyUses? = nil)
      end

      def start : PartCipher
        AesPartCipher.new(@key, @file_aad, @row_group, @column, @ctr, @uses)
      end

      # Does not show the key.
      def inspect(io : IO) : Nil
        to_s(io)
      end
    end

    # Encrypts and decrypts parts of a file, see `PartCipher`.
    #
    # :nodoc:
    class AesPartCipher < PartCipher
      SIZE_BYTES = 4

      # What identifies the file and a part of it, or nothing if the file does without.
      @aad : Bytes
      @file_bytes : Int32
      @context : AesContext
      # Encrypted pages, and everything else that is encrypted, so that a page outlasts its header.
      @page = Bytes.empty
      @other = Bytes.empty

      def initialize(key : Bytes, file_aad : Bytes?, @row_group : Int32, @column : Int32, @ctr : Bool, @uses : KeyUses? = nil)
        raise UnsupportedError.new("Encrypted Parquet files have at most 32768 row groups") if @row_group > Int16::MAX
        raise UnsupportedError.new("Encrypted Parquet files have at most 32768 columns") if @column > Int16::MAX
        @context = AesContext.new(key)
        @file_bytes = file_aad.try(&.size) || 0
        @aad = file_aad ? Bytes.new(@file_bytes + 7) : Bytes.empty
        file_aad.try(&.copy_to(@aad))
      end

      def close : Nil
        @context.close
      end

      # Has to come before each use of the key with a new nonce.
      def count_use : Nil
        @uses.try(&.count)
      end

      def seal(part : EncryptedPart, page : Int32, levels : Bytes, values : Bytes = Bytes.empty) : Bytes
        size = levels.size.to_i64 + values.size
        overhead = SIZE_BYTES + overhead(part)
        raise UnsupportedError.new("#{size} bytes are too many to encrypt as one part of a Parquet file") if size + overhead > Int32::MAX
        count_use
        total = (size + overhead).to_i32
        target = part.page? ? (@page = roomy(@page, total)) : (@other = roomy(@other, total))
        target = target[0, total]
        IO::ByteFormat::LittleEndian.encode(total - SIZE_BYTES, target)
        nonce = target[SIZE_BYTES, AesContext::NONCE_BYTES]
        Random::Secure.random_bytes(nonce)
        body = target.to_unsafe + SIZE_BYTES + AesContext::NONCE_BYTES
        if ctr?(part)
          @context.count(nonce, {levels, values}, body)
        else
          @context.seal(nonce, aad(part, page), {levels, values}, body, target[total - AesContext::TAG_BYTES, AesContext::TAG_BYTES])
        end
        target
      end

      # Returns a nonce and what authenticates `plain`.
      def sign(plain : Bytes, nonce : Bytes) : Bytes
        signature = Bytes.new(FileCipher::SIGNATURE_BYTES)
        nonce.copy_to(signature)
        unused = Bytes.new(plain.size)
        @context.seal(nonce, aad(:footer, 0), {plain}, unused.to_unsafe, signature + AesContext::NONCE_BYTES)
        signature
      end

      def open(part : EncryptedPart, page : Int32, sealed : Bytes, plain : Bytes) : Nil
        size = plain_size(part, sealed.size)
        stated = IO::ByteFormat::LittleEndian.decode(Int32, sealed)
        if stated != sealed.size - SIZE_BYTES || size != plain.size
          raise Error.new("Encrypted #{name(part)} of a Parquet file has #{sealed.size - SIZE_BYTES} bytes instead of #{stated}")
        end
        nonce = sealed[SIZE_BYTES, AesContext::NONCE_BYTES]
        body = sealed[SIZE_BYTES + AesContext::NONCE_BYTES, size]
        return @context.count(nonce, {body}, plain.to_unsafe) if ctr?(part)
        tag = sealed[sealed.size - AesContext::TAG_BYTES, AesContext::TAG_BYTES]
        return if @context.open(nonce, aad(part, page), body, tag, plain.to_unsafe)
        raise Error.new("Cannot decrypt the #{name(part)} of a Parquet file: it was changed, or the key is wrong")
      end

      def plain_size(part : EncryptedPart, size : Int32) : Int32
        plain = size - SIZE_BYTES - overhead(part)
        raise Error.new("Encrypted #{name(part)} of a Parquet file has only #{size} bytes") if plain < 0
        plain
      end

      # The form of DuckDB, which has no AAD, does not count what encryption adds.
      def unstated_bytes : Int32
        @aad.empty? ? SIZE_BYTES + overhead(:data_page) : 0
      end

      private def overhead(part : EncryptedPart) : Int32
        ctr?(part) ? AesContext::NONCE_BYTES : AesContext::NONCE_BYTES + AesContext::TAG_BYTES
      end

      private def ctr?(part : EncryptedPart) : Bool
        @ctr && part.page?
      end

      private def name(part : EncryptedPart) : String
        part.to_s.underscore.gsub('_', ' ')
      end

      # Returns what identifies the place of a part, which it is authenticated with.
      private def aad(part : EncryptedPart, page : Int32) : Bytes
        return @aad if @aad.empty?
        @aad[@file_bytes] = part.value
        return @aad[0, @file_bytes + 1] if part.footer?
        place = @aad + (@file_bytes + 1)
        IO::ByteFormat::LittleEndian.encode(@row_group.to_i16, place)
        IO::ByteFormat::LittleEndian.encode(@column.to_i16, place + 2)
        return @aad[0, @file_bytes + 5] unless part.data_page? || part.data_page_header?
        raise UnsupportedError.new("Encrypted Parquet files have at most 32768 pages per column in a row group") if page > Int16::MAX
        IO::ByteFormat::LittleEndian.encode(page.to_i16, place + 4)
        @aad
      end

      private def roomy(buffer : Bytes, size : Int32) : Bytes
        buffer.size >= size ? buffer : Bytes.new(Math.max(size, Math.min(buffer.size.to_i64 * 2, Int32::MAX.to_i64).to_i32))
      end

      # Does not show the key.
      def inspect(io : IO) : Nil
        to_s(io)
      end
    end
  end
end
