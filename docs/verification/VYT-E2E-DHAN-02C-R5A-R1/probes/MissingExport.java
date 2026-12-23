import jdk.jfr.consumer.RecordingFile;
import java.nio.file.*;
import java.util.*;

/** Retain the real consumer entry and response coordinates of an aborted export.
 * Neither coordinate is a database visibility timestamp.
 */
public final class MissingExport {
    public static void main(String[] args) throws Exception {
        var marker = Files.readAllLines(Path.of(args[0]+".log"), java.nio.charset.StandardCharsets.UTF_16)
                .stream().filter(x -> x.startsWith("CLOCK 2 ")).findFirst().orElseThrow().split(" ");
        long start = Long.parseLong(marker[2]), end = Long.parseLong(marker[3]);
        var records = new TreeMap<Long,long[]>();
        try (var file = new RecordingFile(Path.of(args[0]+".jfr"))) {
            while (file.hasMoreEvents()) {
                var e = file.readEvent();
                var type = e.getEventType().getName();
                if (type.equals("jdk.DataLoss")) throw new AssertionError("recording loss");
                if (!type.equals("mbdc.Path") || !"CONSUME".equals(e.getString("step"))) continue;
                long when = e.getLong("startNs");
                if (when < start || when > end) continue;
                if (records.put(e.getLong("coordinate"),new long[]{when-start,e.getLong("elapsedNs")})!=null)
                    throw new AssertionError("repeated batch start");
            }
        }
        try (var out = Files.newBufferedWriter(Path.of(args[0]+"-consumer.csv"), StandardOpenOption.CREATE_NEW)){
            out.write("startOffset,entryNs,elapsedNs\n");
            for (var row:records.entrySet()){
                var v=row.getValue();
                out.write(row.getKey()+","+v[0]+","+v[1]+"\n");
            }
        }
        System.out.println("Recovered consumer spans "+records.size());
    }
}
