module Arrow
  module Parquet
    # Something that encrypts keys with master keys that never leave it, such as a key
    # management service.
    #
    # ```
    # class Vault < Arrow::Parquet::KeyService
    #   def wrap(key : Bytes, master_key : String) : String
    #     @client.encrypt(master_key, key)
    #   end
    #
    #   def unwrap(wrapped : String, master_key : String) : Bytes
    #     @client.decrypt(master_key, wrapped)
    #   end
    # end
    # ```
    abstract class KeyService
      # Encrypts `key` with the master key of that name.
      abstract def wrap(key : Bytes, master_key : String) : String

      # Undoes `#wrap`.
      abstract def unwrap(wrapped : String, master_key : String) : Bytes
    end

    # Makes keys for encrypted files, and finds them again, in the way of the "crypto
    # factories" of Arrow C++, PyArrow, parquet-java and Spark: each file has its own random
    # keys, stored in it after a `KeyService` encrypted them.
    #
    # With `double_wrapping`, which these programs do too by default, the service only
    # encrypts one key per master key, which encrypts those of the files. That needs far
    # fewer calls.
    #
    # ```
    # require "arrow-parquet/encryption"
    #
    # keys = Arrow::Parquet::KeyRing.new(Vault.new)
    # encryption = Arrow::Parquet::FileEncryption.new(
    #   footer_key: keys.new_key("footer", footer: true),
    #   column_keys: {"salary" => keys.new_key("hr")},
    # )
    # decryption = Arrow::Parquet::FileDecryption.new { |metadata| keys.find(metadata) }
    # ```
    #
    # The keys that encrypt others are kept for `cache_lifetime`, 10 minutes by default as
    # for the other programs. After that, the service is asked again, which may refuse, and
    # new files get other keys.
    #
    # A ring may be used by several fibers and threads at once.
    class KeyRing
      # The version of the format that keys are stored in.
      MATERIAL_TYPE = "PKMT1"

      # At most this many keys are kept.
      private MAX_CACHED = 10_000

      # A key that encrypts others, with its random name and what the service made of it.
      private record WrappingKey, id : Bytes, secret : Bytes, wrapped : String, uses : KeyUses = KeyUses.new

      getter? double_wrapping : Bool
      getter cache_lifetime : Time::Span

      # Keys and when they were stored, the oldest ones first.
      @wrapping_keys = {} of String => {WrappingKey, Time::Instant}
      @unwrapped = {} of {String, String} => {Bytes, Time::Instant}

      # `key_bytes` is the size of the keys that this makes: 16, 24 or 32.
      def initialize(@service : KeyService, @double_wrapping : Bool = true, @key_bytes : Int32 = 16, @cache_lifetime : Time::Span = 10.minutes)
        raise ArgumentError.new("Parquet encryption keys have 16, 24 or 32 bytes, not #{@key_bytes}") unless @key_bytes.in?(16, 24, 32)
        @lock = Mutex.new
      end

      # Returns a new random key, encrypted with the master key of that name in its metadata.
      # A file has a single one for its `footer`.
      def new_key(master_key : String, footer : Bool = false) : EncryptionKey
        key = Random::Secure.random_bytes(@key_bytes)
        wrapping = double_wrapping? ? wrapping_key(master_key) : nil
        material = JSON.build do |json|
          json.object do
            json.field "keyMaterialType", MATERIAL_TYPE
            json.field "internalStorage", true
            json.field "isFooterKey", footer
            if footer
              json.field "kmsInstanceID", "DEFAULT"
              json.field "kmsInstanceURL", "DEFAULT"
            end
            json.field "masterKeyID", master_key
            json.field "doubleWrapping", double_wrapping?
            if wrapping
              wrapping.uses.count
              json.field "keyEncryptionKeyID", Base64.strict_encode(wrapping.id)
              json.field "wrappedKEK", wrapping.wrapped
              json.field "wrappedDEK", Base64.strict_encode(encrypt(key, wrapping.secret, wrapping.id))
            else
              json.field "wrappedDEK", @service.wrap(key, master_key)
            end
          end
        end
        EncryptionKey.new(key, material)
      end

      # Returns the key that is stored in `metadata`. If a file only refers to a key that is
      # stored next to it, `external` has the JSON document in question, which is named
      # `_KEY_MATERIAL_FOR_<file>.json`.
      def find(metadata : Bytes, external : String? = nil) : Bytes
        material = parse(String.new(metadata))
        if material["internalStorage"]?.try(&.as_bool?) == false
          reference = text(material, "keyReference")
          raise Error.new("Parquet encryption key #{reference.inspect} is stored in another file") unless external
          material = parse(text(parse(external), reference))
        end
        master_key = text(material, "masterKeyID")
        wrapped = text(material, "wrappedDEK")
        return @service.unwrap(wrapped, master_key) unless material["doubleWrapping"]?.try(&.as_bool?)
        id = decode(text(material, "keyEncryptionKeyID"))
        decrypt(decode(wrapped), unwrap(text(material, "wrappedKEK"), master_key), id)
      end

      private def wrapping_key(master_key : String) : WrappingKey
        cached(@wrapping_keys, master_key) do
          secret = Random::Secure.random_bytes(16)
          WrappingKey.new(Random::Secure.random_bytes(16), secret, @service.wrap(secret, master_key))
        end
      end

      private def unwrap(wrapped : String, master_key : String) : Bytes
        cached(@unwrapped, {wrapped, master_key}) { @service.unwrap(wrapped, master_key) }
      end

      # Returns what `keys` has for `name`, or stores what the block returns.
      private def cached(keys : Hash(K, {V, Time::Instant}), name : K, & : -> V) : V forall K, V
        @lock.synchronize do
          now = Time.instant
          while (oldest = keys.first_value?) && now - oldest[1] >= @cache_lifetime
            keys.shift
          end
          found = keys[name]?
          return found[0] if found
          value = yield
          keys.shift if keys.size >= MAX_CACHED
          keys[name] = {value, now}
          value
        end
      end

      private def encrypt(key : Bytes, secret : Bytes, id : Bytes) : Bytes
        result = Bytes.new(AesContext::NONCE_BYTES + key.size + AesContext::TAG_BYTES)
        nonce = result[0, AesContext::NONCE_BYTES]
        Random::Secure.random_bytes(nonce)
        with_context(secret) do |context|
          context.seal(nonce, id, {key}, result.to_unsafe + nonce.size, result[nonce.size + key.size, AesContext::TAG_BYTES])
        end
        result
      end

      private def decrypt(sealed : Bytes, secret : Bytes, id : Bytes) : Bytes
        size = sealed.size - AesContext::NONCE_BYTES - AesContext::TAG_BYTES
        raise Error.new("Encrypted Parquet encryption key has only #{sealed.size} bytes") if size < 0
        key = Bytes.new(size)
        opened = with_context(secret) do |context|
          context.open(
            sealed[0, AesContext::NONCE_BYTES], id, sealed[AesContext::NONCE_BYTES, size],
            sealed[sealed.size - AesContext::TAG_BYTES, AesContext::TAG_BYTES], key.to_unsafe,
          )
        end
        raise Error.new("Cannot decrypt a Parquet encryption key: it was changed, or its master key is wrong") unless opened
        key
      end

      private def with_context(secret : Bytes, & : AesContext -> T) : T forall T
        raise Error.new("A key service returned a key of #{secret.size} bytes") unless secret.size.in?(16, 24, 32)
        context = AesContext.new(secret)
        begin
          yield context
        ensure
          context.close
        end
      end

      private def parse(source : String) : Hash(String, JSON::Any)
        JSON.parse(source).as_h? || raise Error.new("Description of a Parquet encryption key is not a JSON object")
      rescue ex : JSON::ParseException
        raise Error.new("Description of a Parquet encryption key is not valid JSON", cause: ex)
      end

      private def text(material : Hash(String, JSON::Any), name : String) : String
        material[name]?.try(&.as_s?) || raise Error.new("Description of a Parquet encryption key lacks #{name.inspect}")
      end

      private def decode(value : String) : Bytes
        Base64.decode(value)
      rescue ex : Base64::Error
        raise Error.new("Description of a Parquet encryption key is not valid Base64", cause: ex)
      end

      # Does not show any keys.
      def inspect(io : IO) : Nil
        to_s(io)
      end
    end
  end
end
