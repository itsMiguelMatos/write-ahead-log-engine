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
    public Wal(Path path) throws IOException {
        channel = FileChannel.open(path, StandardOpenOption.CREATE, StandardOpenOption.READ, StandardOpenOption.WRITE);
        try { lock = channel.tryLock(); if (lock == null) throw new IOException("Already open"); recover(); }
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
        channel.position(0); List<byte[]> records = new ArrayList<>();
        while (channel.position() < channel.size()) {
            long start = channel.position();
            ByteBuffer header = ByteBuffer.allocate(8);
            if (!read(header)) { channel.truncate(start); channel.force(true); break; }
            header.flip(); int size = header.getInt(), crc = header.getInt();
            if (size < 0 || size > MAX) throw new IOException("Invalid record at " + start);
            ByteBuffer body = ByteBuffer.allocate(size);
            if (!read(body)) { channel.truncate(start); channel.force(true); break; }
            if (checksum(body.array()) != crc) throw new IOException("Checksum mismatch at " + start);
            records.add(body.array());
        }
        channel.position(channel.size()); return records;
    }
    public synchronized void append(byte[] data) throws IOException {
        if (data.length > MAX) throw new IllegalArgumentException("Record too large");
        byte[] copy = data.clone();
        ByteBuffer b = ByteBuffer.allocate(8 + copy.length);
        b.putInt(copy.length).putInt(checksum(copy)).put(copy).flip();
        channel.position(channel.size());
        while (b.hasRemaining()) channel.write(b);
        channel.force(true);
    }
    public synchronized void close() throws IOException { try { lock.release(); } finally { channel.close(); } }
}
