require "./spec_helper"
require "../src/arrow-parquet/encryption"

private alias PQ = Arrow::Parquet

private FOOTER_KEY = "0123456789012345".to_slice
private COLUMN_KEY = "1234567890123450".to_slice
private LONG_KEY   = "01234567890123456789012345678901".to_slice

# "Encrypts" keys in the way of the tests of PyArrow.
private class TestService < PQ::KeyService
  KEYS = {"kf" => FOOTER_KEY, "kc1" => COLUMN_KEY}
  getter calls = 0

  def wrap(key : Bytes, master_key : String) : String
    @calls += 1
    Base64.strict_encode(KEYS[master_key] + key)
  end

  def unwrap(wrapped : String, master_key : String) : Bytes
    @calls += 1
    Base64.decode(wrapped)[16..]
  end
end

private def batch(rows : Int32, pool) : Arrow::RecordBatch
  tags = Arrow::ListArray.from_int64_lists(Array.new(rows) { |i| i % 5 == 0 ? nil : Array.new(i % 3) { |k| (i + k).to_i64 } }, pool: pool)
  schema = Arrow::Schema.new([
    Arrow::Field.new("id", Arrow::DataType.int64, nullable: false),
    Arrow::Field.new("name", Arrow::DataType.utf8_view),
    Arrow::Field.new("tags", tags.data_type),
  ])
  Arrow::RecordBatch.new(schema, [
    Arrow::Int64Array.from_values(Array.new(rows, &.to_i64), pool: pool),
    Arrow::Utf8ViewArray.from_nullable(Array.new(rows) { |i| i % 7 == 0 ? nil : "secret #{i % 50}" }, pool: pool),
    tags,
  ] of Arrow::ColumnArray)
end

private def encrypt(rows : Int32, encryption : PQ::Encryption, pool, **options) : IO::Memory
  source = batch(rows, pool)
  io = IO::Memory.new
  PQ::Writer.write_batches([source], source.schema, io, pool, PQ::WriterOptions.new(**options, encryption: encryption))
  io
ensure
  source.try(&.release)
end

private def rows_of(io : IO, decryption : PQ::Decryption?, pool, column : Int32) : String
  meta = PQ::Reader.read_metadata(io, decryption)
  batches = PQ::Reader.read_all(io, pool: pool, projection: [column], metadata: meta)
  begin
    Rendered.rows(batches, 0)
  ensure
    batches.each(&.release)
  end
end

private def expected(rows : Int32, column : Int32, pool) : String
  source = batch(rows, pool)
  begin
    Rendered.rows([source], column)
  ensure
    source.release
  end
end

private def fixture(name : String) : IO::Memory
  IO::Memory.new(File.read("#{__DIR__}/fixtures/#{name}").to_slice)
end

private def contains?(io : IO::Memory, text : String) : Bool
  String.new(io.to_slice, "ISO-8859-1").includes?(text)
end

describe "Parquet encryption" do
  it "round-trips files with every cipher, footer, page version and size of keys" do
    with_checked_pool do |pool|
      wanted = {0, 1, 2}.map { |column| expected(2000, column, pool) }
      {FOOTER_KEY, FOOTER_KEY + COLUMN_KEY[0, 8], LONG_KEY}.each_with_index do |key, i|
        PQ::EncryptionCipher.each do |cipher|
          {false, true}.each do |plaintext_footer|
            encryption = PQ::FileEncryption.new(key, {"name" => COLUMN_KEY}, cipher: cipher, plaintext_footer: plaintext_footer)
            io = encrypt(
              2000, encryption, pool, page_size: 700, row_group_size: 900, data_page_version: 1 + i % 2,
              compression: PQ::Compression::Uncompressed, bloom_filter_columns: ["name"],
            )
            contains?(io, "secret").should be_false
            contains?(io, "PARE").should eq(!plaintext_footer)
            decryption = PQ::FileDecryption.new(key, {"name" => COLUMN_KEY})
            3.times { |column| rows_of(io, decryption, pool, column).should eq(wanted[column]) }

            meta = PQ::Reader.read_metadata(io, decryption)
            meta.row_groups.size.should eq(3)
            meta.row_groups.each do |group|
              group.columns.each do |chunk|
                chunk.encrypted?.should be_true
                PQ::Reader.read_offset_index(io, chunk).not_nil!.page_locations.size.should be > 1
                PQ::Reader.read_column_index(io, chunk).should_not be_nil
              end
              filter = PQ::Reader.read_bloom_filter(io, group.columns[1]).not_nil!
              filter.might_contain?("secret 1", Arrow::DataType.utf8_view).should be_true
            end
          end
        end
      end
    end
  end

  it "skips encrypted pages" do
    with_checked_pool do |pool|
      io = encrypt(5000, PQ::FileEncryption.new(FOOTER_KEY), pool, page_size: 500)
      meta = PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY))
      selection = Slice[0_u32, 1234_u32, 4998_u32]
      batch = PQ::Reader.read_row_group(io, meta, 0, nil, pool, selection: selection)
      Rendered.rows([batch], 0).should eq("[0,1234,4998]")
      Rendered.rows([batch], 1).should eq(%([null,"secret 34",null]))
      Rendered.rows([batch], 2).should eq("[null,[1234],[]]")
      batch.release
    end
  end

  it "reads the columns that it has keys for" do
    with_checked_pool do |pool|
      encryption = PQ::FileEncryption.new(
        PQ::EncryptionKey.new(FOOTER_KEY, "footer"), {"tags" => PQ::EncryptionKey.new(COLUMN_KEY, "tags")}, plaintext_footer: true, encrypt_other_columns: false)
      io = encrypt(100, encryption, pool)
      names = expected(100, 1, pool)
      # Without any keys, as for older readers.
      rows_of(io, nil, pool, 1).should eq(names)
      meta = PQ::Reader.read_metadata(io)
      meta.row_groups[0].columns[1].statistics.should_not be_nil
      meta.row_groups[0].columns[2].statistics.should be_nil
      expect_raises(Arrow::UnsupportedError, /tags.* is encrypted/) { rows_of(io, nil, pool, 2) }

      asked = [] of String
      decryption = PQ::FileDecryption.new do |metadata|
        asked << String.new(metadata)
        {"footer" => FOOTER_KEY, "tags" => COLUMN_KEY}[asked.last]
      end
      rows_of(io, decryption, pool, 2).should eq(expected(100, 2, pool))
      asked.should eq(["footer", "tags"])

      # The footer is encrypted now, and says nothing about the column.
      encryption = PQ::FileEncryption.new(FOOTER_KEY, {"name" => COLUMN_KEY})
      io = encrypt(100, encryption, pool)
      decryption = PQ::FileDecryption.new(FOOTER_KEY)
      rows_of(io, decryption, pool, 0).should eq(expected(100, 0, pool))
      expect_raises(Arrow::UnsupportedError, /column name is encrypted/) { rows_of(io, decryption, pool, 1) }
      expect_raises(Arrow::UnsupportedError, /file is encrypted/) { PQ::Reader.read_metadata(io) }
      # It cannot be used to skip anything either.
      predicate = Arrow::Predicate.eq("name", "nowhere")
      PQ::Reader.read_all(io, pool: pool, projection: [0], predicates: [predicate], metadata: PQ::Reader.read_metadata(io, decryption)).each(&.release)
    end
  end

  it "notices wrong keys, changed files and parts in the wrong place" do
    with_checked_pool do |pool|
      io = encrypt(300, PQ::FileEncryption.new(FOOTER_KEY, aad_prefix: "table/1", store_aad_prefix: false), pool)
      expect_raises(Arrow::Error, /key is wrong/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(COLUMN_KEY, aad_prefix: "table/1")) }
      expect_raises(Arrow::Error, /not in the file/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY)) }
      expect_raises(Arrow::Error, /key is wrong/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY, aad_prefix: "table/2")) }
      expect_raises(Arrow::Error, /not known/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(aad_prefix: "table/1")) }
      decryption = PQ::FileDecryption.new(FOOTER_KEY, aad_prefix: "table/1")
      rows_of(io, decryption, pool, 0).should eq(expected(300, 0, pool))

      bytes = io.to_slice
      chunk = PQ::Reader.read_metadata(io, decryption).row_groups[0].columns[0]
      (chunk.data_page_offset...chunk.data_page_offset + 60).each do |at|
        bytes[at] ^= 4
        expect_raises(Arrow::Error) { rows_of(io, decryption, pool, 0) }
        bytes[at] ^= 4
      end

      # Another file with the same keys, but other contents.
      stored = PQ::FileEncryption.new(FOOTER_KEY, aad_prefix: "a")
      io = encrypt(10, stored, pool)
      expect_raises(Arrow::Error, /another AAD prefix/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY, aad_prefix: "b")) }
      io = encrypt(10, PQ::FileEncryption.new(FOOTER_KEY), pool)
      expect_raises(Arrow::Error, /without the expected AAD prefix/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY, aad_prefix: "b")) }
    end
  end

  it "checks the signature of a footer, and whether there is any" do
    with_checked_pool do |pool|
      io = encrypt(20, PQ::FileEncryption.new(FOOTER_KEY, plaintext_footer: true), pool)
      decryption = PQ::FileDecryption.new(FOOTER_KEY)
      rows_of(io, decryption, pool, 0).should eq(expected(20, 0, pool))
      at = String.new(io.to_slice, "ISO-8859-1").rindex!("tags")
      io.to_slice[at] = 'b'.ord.to_u8
      expect_raises(Arrow::Error, /signature/) { PQ::Reader.read_metadata(io, decryption) }
      PQ::Reader.read_metadata(io, PQ::FileDecryption.new(FOOTER_KEY, check_footer: false)).num_rows.should eq(20)

      source = batch(20, pool)
      plain = IO::Memory.new
      PQ::Writer.write_batches([source], source.schema, plain, pool)
      source.release
      expect_raises(Arrow::Error, /not encrypted/) { PQ::Reader.read_metadata(plain, decryption) }
      rows_of(plain, PQ::FileDecryption.new(FOOTER_KEY, allow_plaintext_files: true), pool, 0).should eq(expected(20, 0, pool))
    end
  end

  it "reads what PyArrow and DuckDB encrypted" do
    with_checked_pool do |pool|
      ring = PQ::KeyRing.new(TestService.new)
      {
        "pyarrow_encrypted_ctr.parquet"  => PQ::FileDecryption.new(FOOTER_KEY, aad_prefix: "here"),
        "pyarrow_encrypted_keys.parquet" => PQ::FileDecryption.new { |metadata| ring.find(metadata) },
        "duckdb_encrypted.parquet"       => PQ::FileDecryption.new(FOOTER_KEY),
      }.each do |name, decryption|
        io = fixture(name)
        rows_of(io, decryption, pool, 0).should eq("[1,2,3]")
        rows_of(io, decryption, pool, 1).should eq(%(["a",null,"a"]))
      end
    end
  end

  it "writes files in the form of DuckDB, and knows them by it" do
    with_checked_pool do |pool|
      wanted = {0, 1, 2}.map { |column| expected(500, column, pool) }
      {1, 2}.each do |version|
        {true, false}.each do |dictionary|
          io = encrypt(
            500, PQ::FileEncryption.duckdb(FOOTER_KEY), pool, data_page_version: version, use_dictionary: dictionary, page_rows: 90,
            row_group_size: 300, compression: PQ::Compression::Uncompressed, bloom_filter_columns: ["name"],
          )
          decryption = PQ::FileDecryption.new(FOOTER_KEY)
          3.times { |column| rows_of(io, decryption, pool, column).should eq(wanted[column]) }
          expect_raises(Arrow::Error, /key is wrong/) { PQ::Reader.read_metadata(io, PQ::FileDecryption.new(COLUMN_KEY)) }

          # The footer begins with AES_GCM_V1 without anything to authenticate.
          bytes = io.to_slice
          footer = bytes.size - 8 - IO::ByteFormat::LittleEndian.decode(UInt32, bytes[-8, 4])
          bytes[footer, 5].should eq(Bytes[0x1c, 0x1c, 0, 0, 0])

          meta = PQ::Reader.read_metadata(io, decryption)
          meta.row_groups.each do |group|
            group.columns.each do |chunk|
              # Neither of these can be read by DuckDB.
              chunk.bloom_filter_offset.should be_nil
              pages = PQ::Reader.read_offset_index(io, chunk).not_nil!.page_locations
              dictionary ? pages.size.should(eq(1)) : pages.size.should(be > 1)

              # Page headers do not count the length, nonce and tag of the page.
              at = pages[0].offset
              size = IO::ByteFormat::LittleEndian.decode(UInt32, bytes[at, 4]) + 4
              cipher = PQ::AesPartCipher.new(FOOTER_KEY, nil, 0, 0, false)
              begin
                plain = Bytes.new(size - 32)
                cipher.open(:data_page_header, 0, bytes[at, size], plain)
                header = PQ::PageHeader.read_thrift(PQ::Thrift::Reader.new(IO::Memory.new(plain)))
                IO::ByteFormat::LittleEndian.decode(UInt32, bytes[at + size, 4]).should eq(header.compressed_page_size + 28)
              ensure
                cipher.close
              end
            end
          end
        end
      end
    end
  end

  it "reads pages of version 2 of parquet-java, which have readable levels" do
    with_checked_pool do |pool|
      ring = PQ::KeyRing.new(TestService.new)
      {
        "parquet_java_encrypted_v2.parquet"     => PQ::FileDecryption.new(FOOTER_KEY),
        "parquet_java_encrypted_ctr_v2.parquet" => PQ::FileDecryption.new { |metadata| ring.find(metadata) },
      }.each do |name, decryption|
        io = fixture(name)
        rows_of(io, decryption, pool, 0).should eq((0...30).to_a.to_json)
        rows_of(io, decryption, pool, 1).should eq(Array.new(30) { |i| i % 7 == 0 ? nil : "secret #{i % 50}" }.to_json)
        tags = Array.new(30) { |i| i % 11 == 0 ? nil : Array.new(i % 4) { |k| (i + k) % 6 == 0 ? nil : i + k } }
        rows_of(io, decryption, pool, 3).should eq(tags.to_json)
      end
    end
  end

  it "writes pages of version 2 for both kinds of programs" do
    with_checked_pool do |pool|
      wanted = {0, 1, 2}.map { |column| expected(100, column, pool) }
      PQ::EncryptionCipher.each do |cipher|
        {true, false}.each do |encrypt_levels|
          encryption = PQ::FileEncryption.new(FOOTER_KEY, cipher: cipher, encrypt_levels: encrypt_levels)
          io = encrypt(100, encryption, pool, data_page_version: 2, compression: PQ::Compression::Uncompressed)
          decryption = PQ::FileDecryption.new(FOOTER_KEY)
          3.times { |column| rows_of(io, decryption, pool, column).should eq(wanted[column]) }
          chunk = PQ::Reader.read_metadata(io, decryption).row_groups[0].columns[2]
          # The page follows its header. The levels start with a run or a group of bits, and
          # the values with their size.
          header = IO::ByteFormat::LittleEndian.decode(Int32, io.to_slice[chunk.data_page_offset, 4])
          page = io.to_slice[(chunk.data_page_offset + 4 + header)...((chunk.dictionary_page_offset || chunk.data_page_offset) + chunk.total_compressed_size)]
          (IO::ByteFormat::LittleEndian.decode(Int32, page) == page.size - 4).should eq(encrypt_levels)
        end
      end
    end
  end

  it "refuses keys after as many uses as are safe" do
    uses = PQ::KeyUses.new(PQ::KeyUses::MAX - 2)
    cipher = PQ::AesPartCipher.new(FOOTER_KEY, "file".to_slice, 0, 0, false, uses)
    2.times { cipher.seal(:data_page, 0, "page".to_slice) }
    2.times { expect_raises(Arrow::Error, /use another one/) { cipher.seal(:data_page, 0, "page".to_slice) } }
    cipher.close
  end

  it "leaves nothing of what it cannot authenticate" do
    cipher = PQ::AesPartCipher.new(FOOTER_KEY, "file".to_slice, 0, 0, false)
    sealed = cipher.seal(:data_page, 0, "a secret page".to_slice).dup
    plain = Bytes.new(13, 1_u8)
    expect_raises(Arrow::Error, /changed/) { cipher.open(:data_page, 1, sealed, plain) }
    plain.all?(&.zero?).should be_true
    cipher.open(:data_page, 0, sealed, plain)
    String.new(plain).should eq("a secret page")
    cipher.close
  end

  it "asks the service again after a while" do
    service = TestService.new
    ring = PQ::KeyRing.new(service, cache_lifetime: 10.minutes)
    key = ring.new_key("kf")
    3.times { ring.new_key("kf"); ring.find(key.metadata.not_nil!) }
    service.calls.should eq(2)
    ring = PQ::KeyRing.new(service, cache_lifetime: Time::Span::ZERO)
    2.times { ring.new_key("kf") }
    2.times { ring.find(key.metadata.not_nil!).should eq(key.key) }
    service.calls.should eq(6)
  end

  it "stores wrapped keys in the file" do
    with_checked_pool do |pool|
      {true, false}.each do |double|
        service = TestService.new
        ring = PQ::KeyRing.new(service, double_wrapping: double, key_bytes: 32)
        encryption = PQ::FileEncryption.new(ring.new_key("kf", footer: true), {"id" => ring.new_key("kc1"), "name" => ring.new_key("kc1")})
        service.calls.should eq(double ? 2 : 3)
        io = encrypt(50, encryption, pool)
        other = PQ::KeyRing.new(TestService.new)
        rows_of(io, PQ::FileDecryption.new { |metadata| other.find(metadata) }, pool, 1).should eq(expected(50, 1, pool))
      end
    end
  end

  it "finds keys that are stored next to a file" do
    ring = PQ::KeyRing.new(TestService.new)
    key = ring.new_key("kf", footer: true)
    external = {"footerKey" => String.new(key.metadata.not_nil!)}.to_json
    reference = %({"keyMaterialType":"PKMT1","internalStorage":false,"keyReference":"footerKey"}).to_slice
    ring.find(reference, external).should eq(key.key)
    expect_raises(Arrow::Error, /another file/) { ring.find(reference) }
    expect_raises(Arrow::Error, /lacks/) { ring.find(reference, "{}") }
    {"", "[]", "{", "{}", %({"masterKeyID":"kf","wrappedDEK":"AAAA","doubleWrapping":true,"keyEncryptionKeyID":"AA==","wrappedKEK":"MDEyMzQ1Njc4OTAxMjM0NTAxMjM0NTY3ODkwMTIzNDU="})}.each do |damaged|
      expect_raises(Arrow::Error) { ring.find(damaged.to_slice) }
    end
  end

  it "refuses invalid keys and columns, and shows no keys" do
    with_checked_pool do |pool|
      expect_raises(ArgumentError, /16, 24 or 32/) { PQ::EncryptionKey.new("short".to_slice) }
      expect_raises(ArgumentError, /16, 24 or 32/) { PQ::FileDecryption.new("short".to_slice) }
      expect_raises(Arrow::SchemaError, /no column "nam"/) { encrypt(1, PQ::FileEncryption.new(FOOTER_KEY, {"nam" => COLUMN_KEY}), pool) }
      encryption = PQ::FileEncryption.new(PQ::EncryptionKey.new(FOOTER_KEY, "id"), {"id" => PQ::EncryptionKey.new(COLUMN_KEY)})
      meta = PQ::Reader.read_metadata(encrypt(1, encryption, pool), decryption = PQ::FileDecryption.new(FOOTER_KEY, {"id" => COLUMN_KEY}))
      shown = {encryption, encryption.footer_key, decryption, PQ::WriterOptions.new(encryption: encryption), meta}.map(&.inspect).join
      shown.should_not contain(FOOTER_KEY[0, 5].join(", "))
      shown.should_not contain(COLUMN_KEY[0, 5].join(", "))
      shown.should_not contain(String.new(FOOTER_KEY))
    end
  end
end
