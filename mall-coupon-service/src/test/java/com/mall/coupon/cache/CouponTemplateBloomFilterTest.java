package com.mall.coupon.cache;

import com.baomidou.mybatisplus.core.MybatisConfiguration;
import com.baomidou.mybatisplus.core.metadata.TableInfoHelper;
import com.mall.common.constants.RedisKey;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.entity.CouponTemplate;
import com.mall.coupon.mapper.CouponTemplateMapper;
import org.apache.ibatis.builder.MapperBuilderAssistant;
import org.junit.jupiter.api.Test;
import org.redisson.api.RBloomFilter;
import org.redisson.api.RedissonClient;
import org.springframework.beans.factory.support.DefaultListableBeanFactory;

import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.Executor;
import java.util.stream.LongStream;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.times;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class CouponTemplateBloomFilterTest {

    @Test
    @SuppressWarnings("unchecked")
    void startupSkipsUnusedFilterAndFirstReadSubmitsOnlyOneNonblockingWarmup() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        var tasks = new ArrayList<Runnable>();
        var workers = new DefaultListableBeanFactory();
        workers.registerSingleton("worker", (Executor) tasks::add);
        var client = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        var mapper = mock(CouponTemplateMapper.class);
        when(client.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        when(bloom.isExists()).thenReturn(true);
        when(mapper.selectList(any())).thenReturn(templates(List.of(2L, 1L)));
        var filter = new CouponTemplateBloomFilter(client, mapper, mock(BusinessMetrics.class));
        filter.configure(workers.getBeanProvider(Executor.class), false);
        filter.onReady();
        verifyNoInteractions(mapper, client);
        filter.add(3L);
        verify(bloom).add(3L);
        assertEquals(0, tasks.size());
        assertTrue(filter.mightContain(2L));
        assertTrue(filter.mightContain(4L));
        assertEquals(1, tasks.size());
        verifyNoInteractions(mapper);
        tasks.get(0).run();
        assertTrue(filter.mightContain(1L));
        assertFalse(filter.mightContain(4L));
        verify(bloom, never()).contains(1L);
        verify(mapper).selectList(any());
    }

    @Test
    void rejectedWarmupDoesNotBlockRequestsOrResubmitOnEveryRead() {
        var workers = new DefaultListableBeanFactory();
        var submissions = new ArrayList<Runnable>();
        workers.registerSingleton("worker", (Executor) task -> {
            submissions.add(task);
            throw new java.util.concurrent.RejectedExecutionException();
        });
        var client = mock(RedissonClient.class);
        var mapper = mock(CouponTemplateMapper.class);
        var filter = new CouponTemplateBloomFilter(client, mapper, mock(BusinessMetrics.class));
        filter.configure(workers.getBeanProvider(Executor.class), false);
        filter.onReady();
        assertTrue(filter.mightContain(1L));
        assertTrue(filter.mightContain(2L));
        assertEquals(1, submissions.size());
        verifyNoInteractions(client, mapper);
    }

    @Test
    @SuppressWarnings("unchecked")
    void warmupAddAndMightContain_shouldFailOpenBeforeWarmupRejectMissingAndFailOpenOnEvictionOrError() {
        TableInfoHelper.initTableInfo(
                new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        when(redisson.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        CouponTemplateMapper mapper = mock(CouponTemplateMapper.class);
        BusinessMetrics metrics = mock(BusinessMetrics.class);

        CouponTemplate t1 = new CouponTemplate();
        t1.setId(1001L);
        when(mapper.selectList(any())).thenReturn(List.of(t1));
        when(bloom.isExists()).thenReturn(true);
        when(bloom.contains(1001L)).thenReturn(true);
        when(bloom.contains(9999L)).thenReturn(false);

        CouponTemplateBloomFilter filter = new CouponTemplateBloomFilter(redisson, mapper, metrics);
        assertTrue(filter.mightContain(9999L));
        assertFalse(filter.mightContain(null));
        filter.add(1001L);
        verify(bloom, never()).add(1001L);

        filter.configure(new DefaultListableBeanFactory().getBeanProvider(Executor.class), true);
        filter.onReady();
        verify(bloom).tryInit(100_000L, 0.001D);
        verify(bloom).add(List.of(1001L));
        assertTrue(filter.mightContain(1001L));
        verify(bloom, never()).contains(1001L);
        assertFalse(filter.mightContain(9999L));
        verify(metrics).recordCouponBloomRejected();

        filter.add(null);
        filter.add(1002L);
        verify(bloom).add(1002L);
        verify(bloom, never()).add((Long) null);

        when(bloom.isExists()).thenReturn(false);
        filter.add(1003L);
        verify(bloom, never()).add(1003L);
        assertTrue(filter.mightContain(9999L));

        when(bloom.isExists()).thenReturn(true);
        filter.warmup();
        doThrow(new RuntimeException("redis error")).when(bloom).add(1004L);
        filter.add(1004L);
        assertTrue(filter.mightContain(9999L));
    }

    @Test
    @SuppressWarnings("unchecked")
    void startupAndRebuildsBoundRedisCallsForALargeTemplateCatalog() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        var client = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        var mapper = mock(CouponTemplateMapper.class);
        when(client.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        when(bloom.tryInit(100_000L, 0.001D)).thenReturn(true, false);
        when(bloom.contains(anyList())).thenAnswer(call -> (long) call.<List<Long>>getArgument(0).size());
        when(mapper.selectList(any())).thenReturn(templates(LongStream.rangeClosed(1, 915).boxed().toList()));
        var filter = new CouponTemplateBloomFilter(client, mapper, mock(BusinessMetrics.class));
        filter.configure(new DefaultListableBeanFactory().getBeanProvider(Executor.class), false);
        filter.onReady();
        verifyNoInteractions(mapper, client);
        filter.warmup();
        verify(bloom, times(8)).add(anyList());
        verify(bloom, never()).contains(anyList());
        filter.warmup();
        verify(bloom, times(8)).add(anyList());
        verify(bloom, times(8)).contains(anyList());
        for (long id = 1; id <= 915; id++) {
            assertTrue(filter.mightContain(id));
        }
        verify(bloom, never()).isExists();
    }

    @Test
    @SuppressWarnings("unchecked")
    void warmupReusesCompleteChunksAndRewritesOnlyIncompleteChunks() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        when(redisson.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        CouponTemplateMapper mapper = mock(CouponTemplateMapper.class);
        var metrics = mock(BusinessMetrics.class);
        var ids = LongStream.rangeClosed(1, 258).boxed().toList();
        when(mapper.selectList(any())).thenReturn(templates(ids));
        when(bloom.contains(ids.subList(0, 128))).thenReturn(128L);
        when(bloom.contains(ids.subList(128, 256))).thenReturn(127L);
        when(bloom.contains(ids.subList(256, 258))).thenReturn(2L);
        var filter = new CouponTemplateBloomFilter(redisson, mapper, metrics);
        filter.warmup();
        verify(bloom, never()).add(ids.subList(0, 128));
        verify(bloom).add(ids.subList(128, 256));
        verify(bloom, never()).add(ids.subList(256, 258));
        verify(metrics).recordBloomWarmup(false, 2);
        verify(metrics).recordBloomWarmup(true, 128);
        assertTrue(filter.mightContain(1L));
        assertTrue(filter.mightContain(258L));
        verify(bloom, never()).isExists();
    }

    @Test
    @SuppressWarnings("unchecked")
    void coldBuildDoesNotProbeAndAPartialFailureCannotEnableNegativeFiltering() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        when(redisson.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        CouponTemplateMapper mapper = mock(CouponTemplateMapper.class);
        var ids = LongStream.rangeClosed(1, 129).boxed().toList();
        when(mapper.selectList(any())).thenReturn(templates(ids));
        when(bloom.tryInit(100_000L, .001D)).thenReturn(true);
        doThrow(new IllegalStateException("lost write")).when(bloom).add(List.of(129L));
        var filter = new CouponTemplateBloomFilter(redisson, mapper, mock(BusinessMetrics.class));
        filter.warmup();
        verify(bloom, never()).contains(ids.subList(0, 128));
        verify(bloom).add(ids.subList(0, 128));
        assertTrue(filter.mightContain(129L));
        assertTrue(filter.mightContain(1001L));
        verify(bloom, never()).isExists();
    }

    @Test
    @SuppressWarnings("unchecked")
    void anOverlappingCommittedTemplateIsNotDroppedOrMaskedByWarmupCompletion() {
        TableInfoHelper.initTableInfo(new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        RedissonClient redisson = mock(RedissonClient.class);
        RBloomFilter<Long> bloom = mock(RBloomFilter.class);
        when(redisson.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter())).thenReturn(bloom);
        CouponTemplateMapper mapper = mock(CouponTemplateMapper.class);
        when(mapper.selectList(any())).thenReturn(templates(List.of(1L)));
        when(bloom.isExists()).thenReturn(true);
        var filter = new CouponTemplateBloomFilter(redisson, mapper, mock(BusinessMetrics.class));
        when(bloom.add(List.of(1L))).thenAnswer(call -> {
            assertTrue(filter.mightContain(2L));
            filter.add(2L);
            filter.warmup();
            return 1L;
        });
        doThrow(new IllegalStateException("write failed")).when(bloom).add(2L);
        filter.warmup();
        verify(bloom).add(2L);
        verify(bloom).add(List.of(1L));
        assertTrue(filter.mightContain(2L));
        verify(bloom, never()).contains(2L);
    }

    private static List<CouponTemplate> templates(List<Long> ids) {
        return ids.stream().map(id -> {
            var template = new CouponTemplate();
            template.setId(id);
            return template;
        }).toList();
    }

    @Test
    void warmup_shouldFailOpenWhenRedisThrows() {
        TableInfoHelper.initTableInfo(
                new MapperBuilderAssistant(new MybatisConfiguration(), ""), CouponTemplate.class);
        RedissonClient redisson = mock(RedissonClient.class);
        when(redisson.<Long>getBloomFilter(RedisKey.couponTemplateBloomFilter()))
                .thenThrow(new RuntimeException("redis unavailable"));
        CouponTemplateMapper mapper = mock(CouponTemplateMapper.class);
        BusinessMetrics metrics = mock(BusinessMetrics.class);

        CouponTemplateBloomFilter filter = new CouponTemplateBloomFilter(redisson, mapper, metrics);
        filter.warmup();
        assertTrue(filter.mightContain(1001L));
    }
}
