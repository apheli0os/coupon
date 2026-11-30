package com.mall.order.service;

import com.mall.common.context.UserContext;
import com.mall.common.exception.BizException;
import com.mall.order.controller.OrderExportController;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.mock.env.MockEnvironment;

import java.io.IOException;
import java.io.OutputStream;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.attribute.FileTime;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.List;
import java.util.UUID;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;

class OrderExportServiceTest {

    @TempDir
    Path directory;

    @Test
    void requiresAdminForGenerationMetadataDataAndDeletion() {
        OrderExportService exports = mock(OrderExportService.class);
        OrderExportController controller = new OrderExportController(exports);
        UserContext.set(77L);
        try {
            UUID id = UUID.randomUUID();
            assertEquals(403, assertThrows(BizException.class, () -> controller.start(null, null, null)).getCode());
            assertEquals(403, assertThrows(BizException.class, () -> controller.status(id)).getCode());
            assertEquals(403, assertThrows(BizException.class, () -> controller.chunk(id, 0)).getCode());
            assertEquals(403, assertThrows(BizException.class, () -> controller.discard(id)).getCode());
            verifyNoInteractions(exports);
        } finally {
            UserContext.clear();
        }
    }

    @Test
    void pendingFileStaysPrivateAndCompletedChunksCanBeRetriedAcrossReplicas() throws Exception {
        OrderSnapshotWriter writer = mock(OrderSnapshotWriter.class);
        CountDownLatch started = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        byte[] first = new byte[OrderExportService.CHUNK_BYTES];
        first[0] = 61;
        byte[] second = {3, 5, 7};
        doAnswer(call -> {
            OutputStream out = call.getArgument(3);
            out.write(first);
            started.countDown();
            if (!release.await(10, TimeUnit.SECONDS)) {
                throw new IOException("test timed out");
            }
            out.write(second);
            return null;
        }).when(writer).write(eq(1), isNull(), isNull(), any(OutputStream.class));
        MockEnvironment env = new MockEnvironment();
        env.setActiveProfiles("sharding");
        OrderExportService service = new OrderExportService(directory.toString(), writer, env);
        OrderExportService peer = new OrderExportService(directory.toString(), writer, env);
        try {
            UUID id = service.start(7, 1, null, null).id();
            assertTrue(started.await(10, TimeUnit.SECONDS));
            Files.setLastModifiedTime(directory.resolve("7_" + id + ".part"), FileTime.from(Instant.now().minusSeconds(300)));
            peer.prune();
            assertEquals("PER_DATABASE", peer.status(7, id).scope());
            assertEquals("RUNNING", peer.status(7, id).state());
            assertEquals(404, assertThrows(BizException.class, () -> peer.chunk(7, id, 0)).getCode());
            assertEquals(429, assertThrows(BizException.class, () -> peer.start(8, null, null, null)).getCode());
            release.countDown();
            awaitPublished(service, id);
            assertEquals(first.length + second.length, peer.status(7, id).bytes());
            assertArrayEquals(first, peer.chunk(7, id, 0));
            assertArrayEquals(second, service.chunk(7, id, first.length));
            assertArrayEquals(second, peer.chunk(7, id, first.length));
            assertEquals(404, assertThrows(BizException.class, () -> peer.status(8, id)).getCode());
            assertEquals(404, assertThrows(BizException.class, () -> peer.chunk(8, id, 0)).getCode());
            assertEquals(404, assertThrows(BizException.class, () -> peer.discard(8, id)).getCode());
            assertEquals(400, assertThrows(BizException.class, () -> service.chunk(7, id, -1)).getCode());
            assertEquals(400, assertThrows(BizException.class, () -> service.chunk(7, id, first.length + second.length)).getCode());
            peer.discard(7, id);
            assertThrows(BizException.class, () -> service.status(7, id));
        } finally {
            release.countDown();
            service.stop();
            peer.stop();
        }
    }

    @Test
    void failedSnapshotPublishesNoBytesAndPrunesOnlyManagedFiles() throws Exception {
        OrderSnapshotWriter writer = mock(OrderSnapshotWriter.class);
        doAnswer(call -> {
            call.<OutputStream>getArgument(3).write(42);
            throw new IOException("failed read");
        }).when(writer).write(eq(0), isNull(), isNull(), any(OutputStream.class));
        OrderExportService service = new OrderExportService(directory.toString(), writer, new MockEnvironment());
        try {
            UUID id = service.start(7, 0, null, null).id();
            awaitPublished(service, id);
            assertEquals("FAILED", service.status(7, id).state());
            assertThrows(BizException.class, () -> service.chunk(7, id, 0));
            Path other = Files.createFile(directory.resolve("keep.txt"));
            FileTime old = FileTime.from(Instant.now().minusSeconds(3600));
            Files.setLastModifiedTime(other, old);
            Files.setLastModifiedTime(directory.resolve("7_" + id + ".failed"), old);
            service.prune();
            assertThrows(BizException.class, () -> service.status(7, id));
            assertTrue(Files.exists(other));
        } finally {
            service.stop();
        }
    }

    @Test
    void processDeathPreservesPublishedChunksAndReleasesAnInterruptedWriter() throws Exception {
        Path args = directory.resolve("probe.args");
        String classpath = System.getProperty("surefire.test.class.path", System.getProperty("java.class.path"));
        Files.write(args, List.of("-Xmx32m", "-XX:MaxMetaspaceSize=64m", "-XX:ActiveProcessorCount=1", "-cp",
                quoteArgument(classpath), WriterProcess.class.getName(), quoteArgument(directory.toString())));
        Path log = directory.resolve("probe.log");
        var child = new ProcessBuilder(Path.of(System.getProperty("java.home"), "bin", "java").toString(), "@" + args)
                .redirectErrorStream(true).redirectOutput(log.toFile()).start();
        var peer = new OrderExportService(directory.toString(), mock(OrderSnapshotWriter.class), new MockEnvironment());
        try {
            Path handshake = directory.resolve("probe.ids");
            for (int attempt = 0; attempt < 500 && child.isAlive() && !Files.isRegularFile(handshake); attempt++) {
                Thread.sleep(20);
            }
            assertTrue(Files.isRegularFile(handshake), () -> readLog(log));
            var ids = Files.readAllLines(handshake).stream().map(UUID::fromString).toList();
            UUID ready = ids.get(0);
            UUID partial = ids.get(1);
            Path pending = directory.resolve("7_" + partial + ".part");
            Files.setLastModifiedTime(pending, FileTime.from(Instant.now().minusSeconds(300)));
            peer.prune();
            assertEquals("RUNNING", peer.status(7, partial).state());
            assertThrows(BizException.class, () -> peer.chunk(7, partial, 0));
            assertEquals(429, assertThrows(BizException.class, () -> peer.start(9, null, null, null)).getCode());
            assertArrayEquals(new byte[]{4, 9}, peer.chunk(7, ready, OrderExportService.CHUNK_BYTES));

            child.destroyForcibly();
            assertTrue(child.waitFor(10, TimeUnit.SECONDS));
            Files.setLastModifiedTime(pending, FileTime.from(Instant.now().minusSeconds(300)));
            assertEquals("PER_DATABASE", peer.status(7, ready).scope());
            assertEquals(OrderExportService.CHUNK_BYTES + 2, peer.status(7, ready).bytes());
            assertArrayEquals(new byte[]{4, 9}, peer.chunk(7, ready, OrderExportService.CHUNK_BYTES));
            assertThrows(BizException.class, () -> peer.chunk(8, ready, 0));
            for (int attempt = 0; attempt < 100 && "RUNNING".equals(peer.status(7, partial).state()); attempt++) {
                peer.prune();
                Thread.sleep(20);
            }
            assertEquals("FAILED", peer.status(7, partial).state());
            assertFalse(Files.exists(pending));
            assertThrows(BizException.class, () -> peer.chunk(7, partial, 0));
            assertThrows(BizException.class, () -> peer.discard(8, partial));
            peer.discard(7, partial);
            var next = peer.start(9, null, null, null);
            assertEquals("RUNNING", next.state());
            awaitPublished(peer, 9, next.id());
        } finally {
            if (child.isAlive()) {
                child.destroyForcibly();
                assertTrue(child.waitFor(10, TimeUnit.SECONDS));
            }
            peer.stop();
        }
    }

    private static String readLog(Path log) {
        try {
            return Files.readString(log);
        } catch (IOException error) {
            return error.toString();
        }
    }

    private static String quoteArgument(String value) {
        return "\"" + value.replace('\\', '/') + "\"";
    }

    public static class WriterProcess {
        public static void main(String[] args) throws Exception {
            Path dir = Path.of(args[0]);
            var started = new CountDownLatch(1);
            var writer = new OrderSnapshotWriter(null, null, null) {
                @Override
                public void write(Integer status, LocalDateTime fromTime, LocalDateTime untilTime, OutputStream out)
                        throws IOException {
                    out.write(new byte[OrderExportService.CHUNK_BYTES]);
                    if (Integer.valueOf(1).equals(status)) {
                        out.write(new byte[]{4, 9});
                    } else {
                        out.flush();
                        started.countDown();
                        try {
                            Thread.sleep(60000);
                        } catch (InterruptedException error) {
                            Thread.currentThread().interrupt();
                            throw new IOException(error);
                        }
                    }
                }
            };
            var env = new MockEnvironment();
            env.setActiveProfiles("sharding");
            var service = new OrderExportService(dir.toString(), writer, env);
            try {
                UUID ready = service.start(7, 1, null, null).id();
                awaitPublished(service, ready);
                UUID partial = startWhenIdle(service);
                if (!started.await(5, TimeUnit.SECONDS)) {
                    throw new IllegalStateException("Writer did not start");
                }
                Path staging = dir.resolve("probe.ids.partial");
                Files.write(staging, List.of(ready.toString(), partial.toString()));
                Files.move(staging, dir.resolve("probe.ids"));
                Thread.sleep(60000);
            } finally {
                service.stop();
            }
        }

        private static UUID startWhenIdle(OrderExportService service) throws Exception {
            for (int attempt = 0; attempt < 100; attempt++) {
                try {
                    return service.start(7, 0, null, null).id();
                } catch (BizException busy) {
                    if (busy.getCode() != 429) {
                        throw busy;
                    }
                    Thread.sleep(10);
                }
            }
            throw new IllegalStateException("First writer did not release admission");
        }
    }

    private static void awaitPublished(OrderExportService service, UUID id) throws Exception {
        awaitPublished(service, 7, id);
    }

    private static void awaitPublished(OrderExportService service, long owner, UUID id) throws Exception {
        long start = System.nanoTime();
        while ("RUNNING".equals(service.status(owner, id).state())) {
            if (System.nanoTime() - start >= TimeUnit.SECONDS.toNanos(10)) {
                throw new AssertionError("Snapshot did not finish");
            }
            Thread.sleep(10);
        }
    }
}
