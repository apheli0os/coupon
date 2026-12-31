import jdk.jfr.consumer.RecordingFile;

import java.io.BufferedWriter;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Path;

public final class WalletCommitClock {
    private WalletCommitClock() { }

    public static void main(String[] args) throws Exception {
        long template = Long.parseLong(args[1]);
        try (var events = new RecordingFile(Path.of(args[0]));
             var output = new BufferedWriter(new OutputStreamWriter(System.out, StandardCharsets.US_ASCII))) {
            while (events.hasMoreEvents()) {
                var event = events.readEvent();
                if (event.getEventType().getName().equals("mall.WalletCommitted") && event.getLong("template") == template) {
                    output.write(event.getLong("claim") + " " + event.getLong("epochMillis"));
                    output.newLine();
                }
            }
        }
    }
}
