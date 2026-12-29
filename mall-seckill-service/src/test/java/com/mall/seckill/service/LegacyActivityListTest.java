package com.mall.seckill.service;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.config.JacksonConfig;
import com.mall.common.exception.BizException;
import com.mall.seckill.controller.SeckillActivityController;
import com.mall.seckill.domain.entity.SeckillActivity;
import com.mall.seckill.mapper.SeckillActivityMapper;
import org.apache.ibatis.cursor.Cursor;
import org.apache.ibatis.mapping.ResultSetType;
import org.apache.ibatis.session.SqlSession;
import org.apache.ibatis.session.SqlSessionFactory;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import org.springframework.http.converter.json.Jackson2ObjectMapperBuilder;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.util.unit.DataSize;

import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.OutputStream;
import java.math.BigDecimal;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.LocalDateTime;
import java.util.Collections;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

class LegacyActivityListTest {
    @TempDir
    Path directory;
    private final SqlSessionFactory sessions = mock(SqlSessionFactory.class);
    private final SqlSession session = mock(SqlSession.class);
    private final SeckillActivityMapper mapper = mock(SeckillActivityMapper.class);
    private final ObjectMapper json = json();

    private static ObjectMapper json() {
        var builder = new Jackson2ObjectMapperBuilder();
        new JacksonConfig().longToStringCustomizer().customize(builder);
        return builder.build();
    }

    @SuppressWarnings("unchecked")
    private Cursor<SeckillActivity> rows(List<SeckillActivity> values) {
        Cursor<SeckillActivity> cursor = mock(Cursor.class);
        when(cursor.iterator()).thenAnswer(invocation -> values.iterator());
        when(mapper.scanByCreationTime()).thenReturn(cursor);
        when(sessions.openSession()).thenReturn(session);
        when(session.getMapper(SeckillActivityMapper.class)).thenReturn(mapper);
        return cursor;
    }

    private LegacyActivityList list(long limit) {
        return new LegacyActivityList(sessions, json, directory.resolve("spool").toString(), DataSize.ofBytes(limit), DataSize.ofBytes(0));
    }

    private void assertClean() throws IOException {
        try (var files = Files.list(directory.resolve("spool"))) {
            assertEquals(0, files.count());
        }
    }

    @Test
    void unspecifiedStorageFollowsTheApplicationArtifactAndExplicitStorageMustBeAbsolute() throws Exception {
        var source = Path.of(LegacyActivityList.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        assertEquals(source.getParent().resolve("legacy-activity-lists"), LegacyActivityList.workDirectory(""));
        assertEquals(directory, LegacyActivityList.workDirectory(directory.toString()));
        assertThrows(IllegalArgumentException.class, () -> LegacyActivityList.workDirectory("relative-to-launcher"));
    }

    @Test
    void forwardsTheOriginalJsonBytesAndClosesSqlBeforeWritingToTheClient() throws Exception {
        var activity = new SeckillActivity();
        activity.setId(9_100_000_000_000_000_001L);
        activity.setName("秒杀\"\n");
        activity.setCreateTime(LocalDateTime.of(2026, 11, 29, 9, 8, 7));
        activity.setOriginalPrice(new BigDecimal("19.90"));
        var older = new SeckillActivity();
        older.setId(7L);
        var values = List.of(activity, older);
        var cursor = rows(values);
        var service = list(65536);
        assertFalse(Files.exists(directory.resolve("spool")));
        var response = new MockHttpServletResponse() {
            @Override
            public void setContentLengthLong(long size) {
                try {
                    verify(cursor).close();
                } catch (IOException e) {
                    throw new AssertionError(e);
                }
                verify(session).close();
                super.setContentLengthLong(size);
            }
        };
        new SeckillActivityController(mock(SeckillActivityService.class), service).list(response);
        var body = response.getContentAsByteArray();
        var tree = json.readTree(body);
        var oldEnvelope = R.ok(values);
        oldEnvelope.setTimestamp(json.treeToValue(tree.get("timestamp"), LocalDateTime.class));
        assertArrayEquals(json.writeValueAsBytes(oldEnvelope), body);
        assertTrue(tree.at("/data/0/id").isTextual());
        assertEquals(body.length, response.getContentLengthLong());
        assertTrue(response.getHeader("Link").contains("/activities/page"));
        assertClean();
    }

    @Test
    void reservedSpaceCannotBeSpentOnAFullExportOrOpenASqlSession() throws Exception {
        var service = new LegacyActivityList(sessions, json, directory.resolve("spool").toString(),
                DataSize.ofBytes(65536), DataSize.ofBytes(Long.MAX_VALUE));
        var body = new ByteArrayOutputStream();
        var error = assertThrows(BizException.class, () -> service.transfer(body, size -> {
            throw new AssertionError("Unexpected snapshot");
        }));
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), error.getCode());
        assertEquals(0, body.size());
        org.mockito.Mockito.verifyNoInteractions(sessions);
        assertClean();
    }

    @Test
    void byteBudgetOrSqlFailureSendsNoPartialArrayAndRemovesTheFile() throws Exception {
        var values = Collections.nCopies(200, new SeckillActivity());
        var cursor = rows(values);
        var service = list(512);
        var output = new ByteArrayOutputStream();
        assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), assertThrows(BizException.class,
                () -> service.transfer(output, size -> { throw new AssertionError(); })).getCode());
        verify(cursor).close();
        assertClean();
        when(mapper.scanByCreationTime()).thenThrow(new IllegalStateException("database unavailable"));
        assertThrows(IllegalStateException.class, () -> service.transfer(output, size -> { throw new AssertionError(); }));
        assertEquals(0, output.size());
        assertClean();
    }

    @Test
    void brokenDownloadReleasesItsSlotAndEmptyResultsRemainAnArray() throws Exception {
        rows(List.of());
        var service = list(65536);
        var broken = new OutputStream() {
            @Override
            public void write(int value) throws IOException {
                throw new IOException("client disconnected");
            }
        };
        assertThrows(IOException.class, () -> service.transfer(broken, length -> { }));
        assertClean();
        var output = new ByteArrayOutputStream();
        service.transfer(output, length -> { });
        var data = json.readTree(output.toByteArray()).get("data");
        assertTrue(data.isArray() && data.isEmpty());
        verify(session, times(2)).close();
        assertClean();
    }

    @Test
    void twoSlowTransfersLeaveNoSqlConnectionsOpenAndAThirdCanUsePagination() throws Exception {
        rows(List.of());
        var service = list(65536);
        var controller = new SeckillActivityController(mock(SeckillActivityService.class), service);
        controller.page(false, null);
        controller.counts();
        assertFalse(Files.exists(directory.resolve("spool")));
        service.transfer(OutputStream.nullOutputStream(), first -> {
            try {
                service.transfer(OutputStream.nullOutputStream(), second -> {
                    verify(session, times(2)).close();
                    var error = assertThrows(BizException.class, () -> service.transfer(OutputStream.nullOutputStream(), size -> { }));
                    assertEquals(ResultCode.SECKILL_SYSTEM_BUSY.getCode(), error.getCode());
                });
            } catch (IOException e) {
                throw new AssertionError(e);
            }
        });
        verify(sessions, times(2)).openSession();
        assertClean();
    }

    @Test
    void mappedStatementSelectsAForwardOnlyMysqlStreamInLegacyOrder() {
        var config = new MybatisConfiguration();
        config.addMapper(SeckillActivityMapper.class);
        var statement = config.getMappedStatement(SeckillActivityMapper.class.getName() + ".scanByCreationTime");
        assertEquals(Integer.MIN_VALUE, statement.getFetchSize());
        assertEquals(ResultSetType.FORWARD_ONLY, statement.getResultSetType());
        assertFalse(statement.isUseCache());
        assertEquals(SeckillActivity.class, statement.getResultMaps().get(0).getType());
        assertEquals("SELECT * FROM seckill_activity ORDER BY create_time DESC", statement.getBoundSql(null).getSql());
    }
}
