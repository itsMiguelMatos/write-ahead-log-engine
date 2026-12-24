package engine;
import java.io.*;
import java.nio.*;
import java.nio.channels.*;
import java.nio.file.*;
import java.util.*;
import java.util.zip.CRC32C;

public final class Wal implements AutoCloseable {
    private static final int MAX = 16 * 1024 * 1024;
    private final FileChannel channel;
    private final FileLock lock;
    private boolean failed;
    private boolean scanning;
    public Wal(Path path) throws IOException {
        channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try { lock = channel.tryLock(); if (lock == null) throw new IOException("Already open"); replay(record -> {}); }
        catch (IOException | RuntimeException e) { channel.close(); throw e; }
    }
    private static int checksum(byte[] bytes) {
        CRC32C crc = new CRC32C(); crc.update(bytes); return (int)crc.getValue();
    }
    private boolean read(ByteBuffer b) throws IOException {
        while (b.hasRemaining()) if (channel.read(b) < 0) return false;
        return true;
    }
    public synchronized List<byte[]> recover() throws IOException {
        List<byte[]> records = new ArrayList<>();
        replay(records::add);
        return records;
    }
    public synchronized void replay(java.util.function.Consumer<byte[]> consumer) throws IOException {
        Objects.requireNonNull(consumer);
        if (!channel.isOpen() || failed || scanning) throw new IOException("Journal unavailable");
        scanning = true;
        try {
        channel.position(0);
        while (channel.position() < channel.size()) {
            long start = channel.position();
            ByteBuffer header = ByteBuffer.allocate(8);
            if (!read(header)) { channel.truncate(start); channel.force(true); break; }
            header.flip(); int size = header.getInt(), crc = header.getInt();
            if (size < 0 || size > MAX) throw new IOException("Invalid record at " + start);
            ByteBuffer body = ByteBuffer.allocate(size);
            if (!read(body)) { channel.truncate(start); channel.force(true); break; }
            if (checksum(body.array()) != crc) throw new IOException("Checksum mismatch at " + start);
            consumer.accept(body.array());
        }
        channel.position(channel.size());
        } finally { scanning = false; }
    }
    public synchronized void append(byte[] data) throws IOException {
        appendBatch(List.of(data));
    }
    public synchronized void appendBatch(List<byte[]> records) throws IOException {
        if (!channel.isOpen() || failed || scanning) throw new IOException("Journal unavailable");
        List<byte[]> copies = new ArrayList<>();
        long batchBytes=0;
        for (byte[] data : records) {
        if (data.length > MAX) throw new IllegalArgumentException("Record too large");
        batchBytes+=8L+data.length;
        if(batchBytes>64L*1024*1024)throw new IllegalArgumentException("Batch exceeds 64 MiB");
        copies.add(data.clone());
        }
        try {
        channel.position(channel.size());
        for (byte[] copy : copies) {
        ByteBuffer b = ByteBuffer.allocate(8 + copy.length);
        b.putInt(copy.length).putInt(checksum(copy)).put(copy).flip();
        while (b.hasRemaining()) channel.write(b);
        }
        channel.force(true);
        } catch (IOException | RuntimeException e) { failed = true; throw e; }
    }
    public synchronized void close() throws IOException { if (scanning) throw new IOException("Replay in progress"); if (!channel.isOpen()) return; try { lock.release(); } finally { channel.close(); } }
}
