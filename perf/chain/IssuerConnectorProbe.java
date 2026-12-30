import com.sun.tools.attach.VirtualMachine;
import java.io.IOException;
import java.net.ServerSocket;
import java.net.Socket;
import java.nio.file.Path;
import java.rmi.server.RMISocketFactory;
import java.util.Arrays;
import javax.management.ObjectName;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;

public final class IssuerConnectorProbe {
    private static final class LoopbackOnly extends RMISocketFactory {
        public Socket createSocket(String host, int port) throws IOException {
            return new Socket("127.0.0.1", port);
        }

        public ServerSocket createServerSocket(int port) throws IOException {
            throw new IOException();
        }
    }

    private static boolean issuer(ProcessHandle process, String jar, int port) {
        var args = Arrays.asList(process.info().arguments().orElse(new String[0]));
        int index = args.indexOf("-jar");
        return index >= 0 && index + 1 < args.size() && args.get(index + 1).equals(jar)
                && args.contains("--server.address=127.0.0.1") && args.contains("--server.port=" + port);
    }

    static boolean supports(String control, String profile, String buckets, String wait) {
        if (!"2".equals(buckets) || !"12".equals(wait)) {
            return false;
        }
        if ("striped-keepalive".equals(control)) {
            return "64x256".equals(profile);
        }
        return "64x128".equals(profile) && control != null && switch (control) {
            case "striped-fused", "striped-fused-reverse", "striped-fill", "striped-fill-reverse",
                    "striped-fetch", "striped-fetch-reverse" -> true;
            default -> false;
        };
    }

    public static void main(String[] args) {
        String step = "scope";
        try {
            if (args.length != 0 || !"true".equals(System.getenv("GITHUB_ACTIONS"))
                    || !"Linux".equals(System.getenv("RUNNER_OS"))
                    || !"github-hosted".equals(System.getenv("RUNNER_ENVIRONMENT"))
                    || !supports(System.getenv("ISSUER_CONTROL"), System.getenv("ISSUER_PROFILE"),
                            System.getenv("ISSUER_BUCKETS"), System.getenv("ISSUER_WAIT_MS"))) {
                throw new IllegalStateException();
            }
            int port = switch (System.getenv("CHECKOUT_SECOND_STACK")) {
                case "false" -> 23181;
                case "true" -> 24181;
                default -> throw new IllegalStateException();
            };
            step = "process";
            String jar = Path.of("mall-coupon-service/target/mall-coupon-service-1.0.0-SNAPSHOT.jar").toRealPath().toString();
            var matches = ProcessHandle.current().parent().orElseThrow().children()
                    .filter(child -> issuer(child, jar, port)).toList();
            if (matches.size() != 1) {
                throw new IllegalStateException();
            }
            long pid = matches.get(0).pid();
            step = "attach";
            var vm = VirtualMachine.attach(Long.toString(pid));
            String address;
            try {
                address = vm.getAgentProperties().getProperty("com.sun.management.jmxremote.localConnectorAddress");
                if (address == null) {
                    address = vm.startLocalManagementAgent();
                }
            } finally {
                vm.detach();
            }
            step = "connector";
            var url = new JMXServiceURL(address);
            if (!"rmi".equals(url.getProtocol()) || !url.getURLPath().startsWith("/stub/")) {
                throw new IllegalStateException();
            }
            RMISocketFactory.setSocketFactory(new LoopbackOnly());
            try (var client = JMXConnectorFactory.connect(url)) {
                step = "attribute";
                var beans = client.getMBeanServerConnection();
                var names = beans.queryNames(new ObjectName("*:type=Connector,port=" + port + ",*"), null);
                if (names.size() != 1) {
                    throw new IllegalStateException();
                }
                var connector = names.iterator().next();
                var bound = beans.getAttribute(connector, "localPort");
                var limit = beans.getAttribute(connector, "maxKeepAliveRequests");
                System.out.println(pid + " " + bound + " " + limit);
            }
        } catch (Exception failure) {
            System.out.println("unavailable " + step);
        }
    }
}
