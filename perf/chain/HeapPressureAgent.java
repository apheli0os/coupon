import java.lang.instrument.Instrumentation;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.ArrayList;

public final class HeapPressureAgent {
    public static void premain(String trigger, Instrumentation instrumentation) {
        Thread experiment = new Thread(() -> {
            try {
                while (!Files.isRegularFile(Path.of(trigger))) {
                    Thread.sleep(100);
                }
            } catch (InterruptedException interrupted) {
                Thread.currentThread().interrupt();
                return;
            }
            var retained = new ArrayList<byte[]>();
            while (true) {
                retained.add(new byte[256 * 1024]);
            }
        }, "isolated-heap-drill");
        experiment.setDaemon(true);
        experiment.start();
    }
}
