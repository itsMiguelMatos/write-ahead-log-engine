# Write-ahead log engine

A storage service should not acknowledge an operation before its recovery information reaches durable storage. This library supplies that journal, leaving the interpretation of records to the caller.

## Record layout

```text
offset 0       4       8
       | size  | CRC32C| payload ... |
       | int32 | int32 | size bytes  |
```

The length bounds allocation during recovery. CRC32C detects accidental payload corruption; it is not an authentication mechanism. The file lock prevents two cooperating writers from interleaving records.

## Usage

```java
try (var wal = new engine.Wal(java.nio.file.Path.of("journal.bin"))) {
    wal.append("PUT account 42".getBytes(java.nio.charset.StandardCharsets.UTF_8));
    for (byte[] record : wal.recover())
        System.out.println(new String(record, java.nio.charset.StandardCharsets.UTF_8));
}
```

Append writes the entire record and calls FileChannel.force(true). Recovery scans sequentially, truncating an incomplete final header or payload. A complete record with an invalid checksum raises an exception instead of silently discarding data.

## Boundaries

Recovery takes O(total payload bytes) time and memory. This implementation has no checkpoint or log rotation yet. The caller must provide transaction semantics and idempotent replay. A failed append requires closing and reopening the journal before further writes. Durability depends on the filesystem and device honoring force. The header itself is not checksummed.

Build with Java 17 and Maven: `mvn package`.
