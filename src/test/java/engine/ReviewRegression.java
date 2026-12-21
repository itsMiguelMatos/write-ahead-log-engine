package engine;
import java.io.*;
import java.nio.file.*;
import java.util.*;

public final class ReviewRegression {
    private static void check(boolean condition) { if (!condition) throw new AssertionError("Regression check failed"); }
    public static void main(String[] args) throws Exception {
        Path p = Files.createTempFile("wal-review", ".bin");
        try {
            try (var wal = new Wal(p)) {
                wal.appendBatch(List.of(new byte[]{1}, new byte[]{2}));
                var records = new ArrayList<byte[]>();
                wal.replay(records::add);
                check(records.size() == 2 && records.get(1)[0] == 2);
            }
            Files.write(p, new byte[]{0,0,0}, StandardOpenOption.APPEND);
            try (var wal = new Wal(p)) { check(wal.recover().size() == 2); }
            check(Files.size(p) == 18);
        } finally { Files.deleteIfExists(p); }
    }
}
