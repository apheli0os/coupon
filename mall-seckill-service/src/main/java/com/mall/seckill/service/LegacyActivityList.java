package com.mall.seckill.service;

import com.fasterxml.jackson.core.JsonGenerator;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;
import com.mall.seckill.mapper.SeckillActivityMapper;
import org.apache.ibatis.session.SqlSessionFactory;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.system.ApplicationHome;
import org.springframework.stereotype.Service;
import org.springframework.util.unit.DataSize;

import java.io.IOException;
import java.io.OutputStream;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.channels.Channels;
import java.nio.channels.FileChannel;
import java.nio.channels.WritableByteChannel;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.util.UUID;
import java.util.concurrent.Semaphore;
import java.util.function.LongConsumer;

@Service
public final class LegacyActivityList {
    private static final int MAX_TRANSFERS = 2;
    private final Semaphore transfers = new Semaphore(MAX_TRANSFERS);
    private final SqlSessionFactory sessions;
    private final ObjectMapper json;
    private final Path directory;
    private final long maxBytes;
    private final long reserveBytes;

    public LegacyActivityList(SqlSessionFactory sessions, ObjectMapper json,
            @Value("${mall.seckill.legacy-list.directory}") String directory,
            @Value("${mall.seckill.legacy-list.max-size}") DataSize maxSize,
            @Value("${mall.seckill.legacy-list.reserve-space}") DataSize reserveSpace) {
        this.sessions = sessions;
        this.json = json;
        this.directory = workDirectory(directory);
        this.maxBytes = maxSize.toBytes();
        this.reserveBytes = reserveSpace.toBytes();
        if (maxBytes <= 0 || reserveBytes < 0) {
            throw new IllegalArgumentException("Invalid legacy activity snapshot storage budget");
        }
    }

    static Path workDirectory(String configured) {
        if (!configured.isBlank()) {
            Path explicit = Path.of(configured);
            if (!explicit.isAbsolute()) {
                throw new IllegalArgumentException("Legacy activity snapshot directory must be an absolute work-volume path");
            }
            return explicit.normalize();
        }
        var code = LegacyActivityList.class.getProtectionDomain().getCodeSource();
        if (code == null) {
            return null;
        }
        var location = code.getLocation();
        var source = "file".equals(location.getProtocol()) ? Path.of(URI.create(location.toExternalForm())).toFile()
                : new ApplicationHome(LegacyActivityList.class).getSource();
        if (source == null || !source.isAbsolute() || source.getParentFile() == null) {
            return null;
        }
        return source.getParentFile().toPath().resolve("legacy-activity-lists").normalize();
    }

    public void transfer(OutputStream destination, LongConsumer contentLength) throws IOException {
        if (directory == null || !transfers.tryAcquire()) {
            throw unavailable();
        }
        try {
            Files.createDirectories(directory);
            long budget = Math.min(maxBytes, (Files.getFileStore(directory).getUsableSpace() - reserveBytes) / MAX_TRANSFERS);
            if (budget <= 0) {
                throw unavailable();
            }
            Path path = directory.resolve(UUID.randomUUID() + ".json");
            try (var file = FileChannel.open(path, StandardOpenOption.CREATE_NEW, StandardOpenOption.READ,
                    StandardOpenOption.WRITE, StandardOpenOption.DELETE_ON_CLOSE)) {
                writeSnapshot(file, budget);
                contentLength.accept(file.size());
                file.position(0);
                Channels.newInputStream(file).transferTo(destination);
            }
        } finally {
            transfers.release();
        }
    }

    private void writeSnapshot(FileChannel file, long budget) throws IOException {
        try (var session = sessions.openSession();
             var rows = session.getMapper(SeckillActivityMapper.class).scanByCreationTime();
             var generator = json.getFactory().createGenerator(Channels.newOutputStream(new SnapshotChannel(file, budget)))) {
            generator.disable(JsonGenerator.Feature.AUTO_CLOSE_TARGET);
            json.writeValue(generator, R.ok(rows.iterator()));
        } catch (SnapshotTooLarge e) {
            throw unavailable();
        }
    }

    private static BizException unavailable() {
        return new BizException(ResultCode.SECKILL_SYSTEM_BUSY, "完整活动列表暂不可用，请使用 /api/seckill/activities/page");
    }

    private record SnapshotChannel(FileChannel file, long budget) implements WritableByteChannel {
        @Override
        public int write(ByteBuffer source) throws IOException {
            if (source.remaining() > budget - file.position()) {
                throw new SnapshotTooLarge();
            }
            return file.write(source);
        }

        @Override
        public boolean isOpen() {
            return file.isOpen();
        }

        @Override
        public void close() throws IOException {
            file.close();
        }
    }

    private static final class SnapshotTooLarge extends IOException {
        private static final long serialVersionUID = 1L;
    }
}
