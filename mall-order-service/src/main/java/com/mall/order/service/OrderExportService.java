package com.mall.order.service;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import jakarta.annotation.PreDestroy;
import lombok.extern.slf4j.Slf4j;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.core.env.Environment;
import org.springframework.core.env.Profiles;
import org.springframework.scheduling.annotation.Scheduled;
import org.springframework.stereotype.Service;

import java.io.BufferedOutputStream;
import java.io.IOException;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.FileLock;
import java.nio.channels.OverlappingFileLockException;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.FileSystems;
import java.nio.file.LinkOption;
import java.nio.file.NoSuchFileException;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.nio.file.attribute.BasicFileAttributes;
import java.nio.file.attribute.PosixFilePermissions;
import java.time.Duration;
import java.time.Instant;
import java.time.LocalDateTime;
import java.util.UUID;
import java.util.Set;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.regex.Pattern;

@Slf4j
@Service
public class OrderExportService {

    static final int CHUNK_BYTES = 512 * 1024;
    private static final Duration RETENTION = Duration.ofMinutes(30);
    private static final Duration ABANDONED_AFTER = Duration.ofMinutes(3);
    private static final int MAX_FILES = 4;
    private static final Set<Path> LOCAL_LEASES = ConcurrentHashMap.newKeySet();
    private static final Pattern EXPORT_NAME = Pattern.compile("-?\\d+_[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}\\.(part|ready|failed|scope)");
    private final Path directory;
    private final OrderSnapshotWriter writer;
    private final String scope;
    private final ExecutorService worker = Executors.newSingleThreadExecutor();

    public OrderExportService(
            @Value("${mall.order.export-directory:${MALL_ORDER_EXPORT_DIRECTORY:${java.io.tmpdir}/mall-order-exports}}") String directory,
            OrderSnapshotWriter writer, Environment environment) {
        this.directory = Path.of(directory).toAbsolutePath().normalize();
        this.writer = writer;
        scope = environment.acceptsProfiles(Profiles.of("sharding")) ? "PER_DATABASE" : "SINGLE_DATABASE";
    }

    public record Snapshot(UUID id, String state, long bytes, String scope) { }

    public Snapshot start(long owner, Integer status, LocalDateTime fromTime, LocalDateTime untilTime) throws IOException {
        if (status != null && (status < 0 || status > 2)) {
            throw new BizException(ResultCode.PARAM_ERROR, "无效的订单状态");
        }
        if (fromTime != null && untilTime != null && !fromTime.isBefore(untilTime)) {
            throw new BizException(ResultCode.PARAM_ERROR, "截止时间必须晚于开始时间");
        }
        UUID id = UUID.randomUUID();
        Path pending = artifact(owner, id, "part");
        ensureDirectory();
        Lease lease = tryLease();
        if (lease == null) {
            throw busy();
        }
        boolean submitted = false;
        try {
            pruneUnderLease();
            try (var entries = Files.newDirectoryStream(directory)) {
                int retained = 0;
                for (Path entry : entries) {
                    String name = directory.relativize(entry).toString();
                    if (!EXPORT_NAME.matcher(name).matches() || name.endsWith(".ready") || name.endsWith(".scope")) {
                        continue;
                    }
                    if (++retained >= MAX_FILES || name.endsWith(".part") && !Files.exists(sibling(entry, "ready"), LinkOption.NOFOLLOW_LINKS)) {
                        throw busy();
                    }
                }
            }
            Path marker = sibling(pending, "scope");
            Files.writeString(marker, scope, StandardOpenOption.CREATE_NEW, StandardOpenOption.WRITE);
            try {
                if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
                    Files.createFile(pending, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rw-------")));
                } else {
                    Files.createFile(pending);
                }
                try {
                    worker.execute(new ExportTask(lease, () -> generate(owner, id, status, fromTime, untilTime, pending),
                            () -> fail(pending)));
                    submitted = true;
                } catch (RuntimeException rejected) {
                    Files.deleteIfExists(pending);
                    throw rejected;
                }
            } catch (IOException | RuntimeException e) {
                Files.deleteIfExists(marker);
                throw e;
            }
        } finally {
            if (!submitted) {
                lease.close();
            }
        }
        return new Snapshot(id, "RUNNING", 0, scope);
    }

    public Snapshot status(long owner, UUID id) throws IOException {
        Path data = artifact(owner, id, "part");
        Path ready = artifact(owner, id, "ready");
        if (Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS)) {
            try {
                var metadata = Files.readAttributes(data, BasicFileAttributes.class, LinkOption.NOFOLLOW_LINKS);
                if (!metadata.isRegularFile()) {
                    throw missing();
                }
                return new Snapshot(id, "READY", metadata.size(), originScope(data));
            } catch (NoSuchFileException e) {
                throw missing();
            }
        }
        Path failed = artifact(owner, id, "failed");
        if (Files.isRegularFile(failed, LinkOption.NOFOLLOW_LINKS)) {
            return new Snapshot(id, "FAILED", 0, originScope(data));
        }
        if (Files.isRegularFile(data, LinkOption.NOFOLLOW_LINKS)) {
            return new Snapshot(id, "RUNNING", 0, originScope(data));
        }
        if (Files.isRegularFile(failed, LinkOption.NOFOLLOW_LINKS)) {
            return new Snapshot(id, "FAILED", 0, originScope(data));
        }
        throw missing();
    }

    public byte[] chunk(long owner, UUID id, long offset) throws IOException {
        Path ready = artifact(owner, id, "ready");
        if (!Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS)) {
            throw missing();
        }
        try (FileChannel input = FileChannel.open(artifact(owner, id, "part"), StandardOpenOption.READ, LinkOption.NOFOLLOW_LINKS)) {
            long remaining = input.size() - offset;
            if (offset < 0 || remaining <= 0) {
                throw new BizException(ResultCode.PARAM_ERROR, "无效的下载偏移");
            }
            ByteBuffer buffer = ByteBuffer.allocate((int) Math.min(CHUNK_BYTES, remaining));
            input.position(offset);
            while (buffer.hasRemaining()) {
                if (input.read(buffer) < 0) {
                    throw new IOException("Incomplete order snapshot");
                }
            }
            return buffer.array();
        } catch (NoSuchFileException e) {
            throw missing();
        }
    }

    public void discard(long owner, UUID id) throws IOException {
        Path ready = artifact(owner, id, "ready");
        Path failed = artifact(owner, id, "failed");
        if (!Files.isRegularFile(ready, LinkOption.NOFOLLOW_LINKS) && !Files.isRegularFile(failed, LinkOption.NOFOLLOW_LINKS)) {
            throw missing();
        }
        Files.deleteIfExists(artifact(owner, id, "part"));
        Files.deleteIfExists(ready);
        Files.deleteIfExists(failed);
        Files.deleteIfExists(artifact(owner, id, "scope"));
    }

    @Scheduled(fixedDelay = 60000)
    public void prune() throws IOException {
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        try (Lease lease = tryLease()) {
            if (lease != null) {
                pruneUnderLease();
            }
        }
    }

    private void pruneUnderLease() throws IOException {
        Instant now = Instant.now();
        try (var entries = Files.newDirectoryStream(directory)) {
            for (Path entry : entries) {
                try {
                    pruneEntry(entry, now);
                } catch (NoSuchFileException ignored) {
                    continue;
                }
            }
        }
    }

    private void pruneEntry(Path entry, Instant now) throws IOException {
        var name = EXPORT_NAME.matcher(directory.relativize(entry).toString());
        if (!name.matches() || !Files.isRegularFile(entry, LinkOption.NOFOLLOW_LINKS)) {
            return;
        }
        String extension = name.group(1);
        Duration age = "part".equals(extension) ? ABANDONED_AFTER : RETENTION;
        if (!Files.getLastModifiedTime(entry, LinkOption.NOFOLLOW_LINKS).toInstant().isBefore(now.minus(age))) {
            return;
        }
        switch (extension) {
            case "part" -> {
                if (!Files.isRegularFile(sibling(entry, "ready"), LinkOption.NOFOLLOW_LINKS)) {
                    fail(entry);
                }
            }
            case "scope" -> {
                if (!Files.exists(sibling(entry, "part"), LinkOption.NOFOLLOW_LINKS)
                        && !Files.exists(sibling(entry, "ready"), LinkOption.NOFOLLOW_LINKS)
                        && !Files.exists(sibling(entry, "failed"), LinkOption.NOFOLLOW_LINKS)) {
                    Files.deleteIfExists(entry);
                }
            }
            default -> {
                Files.deleteIfExists(sibling(entry, "part"));
                Files.deleteIfExists(entry);
                Files.deleteIfExists(sibling(entry, "scope"));
            }
        }
    }

    @PreDestroy
    public void stop() {
        for (Runnable waiting : worker.shutdownNow()) {
            ((ExportTask) waiting).abandon();
        }
    }

    private Lease tryLease() throws IOException {
        Path key = directory.toRealPath();
        if (!LOCAL_LEASES.add(key)) {
            return null;
        }
        FileChannel channel = null;
        boolean acquired = false;
        try {
            channel = FileChannel.open(key.resolve(".admission.lock"), StandardOpenOption.CREATE,
                    StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
            var lock = channel.tryLock();
            if (lock == null) {
                return null;
            }
            acquired = true;
            return new Lease(key, lock);
        } catch (OverlappingFileLockException ignored) {
            return null;
        } finally {
            if (!acquired) {
                try {
                    if (channel != null) {
                        channel.close();
                    }
                } finally {
                    LOCAL_LEASES.remove(key);
                }
            }
        }
    }

    private record Lease(Path key, FileLock lock) implements AutoCloseable {
        @Override
        public void close() {
            try {
                lock.channel().close();
            } catch (IOException error) {
                log.error("Cannot release order export lease", error);
            } finally {
                LOCAL_LEASES.remove(key);
            }
        }
    }

    private record ExportTask(Lease lease, Runnable generate, Runnable fail) implements Runnable {
        @Override
        public void run() {
            try (lease) { generate.run(); }
        }

        void abandon() {
            try (lease) { fail.run(); }
        }
    }

    private void ensureDirectory() throws IOException {
        if (FileSystems.getDefault().supportedFileAttributeViews().contains("posix")) {
            Files.createDirectories(directory, PosixFilePermissions.asFileAttribute(PosixFilePermissions.fromString("rwx------")));
        } else {
            Files.createDirectories(directory);
        }
        if (!Files.isDirectory(directory, LinkOption.NOFOLLOW_LINKS)) {
            throw new IOException("Invalid order snapshot directory");
        }
    }

    private void generate(long owner, UUID id, Integer status, LocalDateTime fromTime, LocalDateTime untilTime, Path pending) {
        try {
            try (FileChannel file = FileChannel.open(pending, StandardOpenOption.WRITE, LinkOption.NOFOLLOW_LINKS);
                 var output = new BufferedOutputStream(Channels.newOutputStream(file))) {
                writer.write(status, fromTime, untilTime, output);
                output.flush();
                file.force(true);
            }
            Files.createFile(artifact(owner, id, "ready"));
        } catch (Exception failure) {
            log.warn("Order snapshot {} failed", id, failure);
            fail(pending);
        }
    }

    private void fail(Path pending) {
        try {
            Path marker = sibling(pending, "failed");
            if (!Files.isRegularFile(marker, LinkOption.NOFOLLOW_LINKS)) {
                Files.createFile(marker);
            }
            Files.deleteIfExists(pending);
        } catch (IOException error) {
            log.error("Cannot retire incomplete order snapshot {}", pending.getFileName(), error);
        }
    }

    private Path artifact(long owner, UUID id, String extension) {
        return directory.resolve(owner + "_" + id + "." + extension);
    }

    private String originScope(Path data) throws IOException {
        Path marker = sibling(data, "scope");
        if (!Files.exists(marker, LinkOption.NOFOLLOW_LINKS)) {
            return scope;
        }
        byte[] content;
        try (var input = Files.newInputStream(marker, LinkOption.NOFOLLOW_LINKS)) {
            content = input.readNBytes(32);
        }
        String origin = new String(content, StandardCharsets.UTF_8);
        if (!"PER_DATABASE".equals(origin) && !"SINGLE_DATABASE".equals(origin)) {
            throw new IOException("Invalid order snapshot scope");
        }
        return origin;
    }

    private Path sibling(Path file, String extension) {
        String name = directory.relativize(file).toString();
        return file.resolveSibling(name.substring(0, name.lastIndexOf('.') + 1) + extension);
    }

    private static BizException busy() {
        return new BizException(ResultCode.TOO_MANY_REQUESTS, "导出任务已满，请稍后重试或删除已完成的快照");
    }

    private static BizException missing() {
        return new BizException(ResultCode.NOT_FOUND, "导出文件尚不可用或已过期");
    }
}
