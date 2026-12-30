package com.mall.coupon.service.impl;

import com.mall.common.context.UserContext;
import com.mall.common.metrics.BusinessMetrics;
import com.mall.coupon.domain.model.CouponIssue;
import com.mall.coupon.domain.vo.CouponClaimReceipt;
import com.mall.coupon.service.impl.CouponIssueLedger.Acceptance;
import com.mall.coupon.service.impl.CouponIssueLedger.Outcome;
import com.mall.coupon.service.impl.CouponIssueLedger.Request;
import com.zaxxer.hikari.HikariDataSource;
import io.micrometer.core.instrument.simple.SimpleMeterRegistry;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.CsvSource;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.mock.env.MockEnvironment;
import org.springframework.test.util.ReflectionTestUtils;

import java.sql.SQLException;
import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyList;
import static org.mockito.ArgumentMatchers.anyLong;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;

class DirectWalletContractTest {
    private final CouponIssueLedger ledger = mock();
    private final CouponIssueSnapshot snapshots = mock();
    private final CouponIssueMetrics metrics = mock();
    private final BusinessMetrics businessMetrics = mock();
    private final KafkaTemplate<String, Object> kafka = mock();
    private final CouponAdmissionReadAhead readAhead = mock();
    private final CouponInitialPublisher publisher = mock();
    private final DirectCouponWallet wallet = mock();
    private final CouponIssueBatcher batcher = new CouponIssueBatcher(ledger, metrics, 32, 128, 2000);
    private final CouponIssueRequests requests =
            new CouponIssueRequests(ledger, snapshots, metrics, businessMetrics, kafka, batcher);

    @AfterEach
    void signOut() {
        UserContext.clear();
    }

    @Test
    void singletonClaimAndRetryReturnDeliveredThroughWallet() {
        signInWithDirectWallet();
        when(wallet.accept(eq(42L), anyList()))
                .thenAnswer(call -> singletonOutcome(call.getArgument(1), true))
                .thenAnswer(call -> singletonOutcome(call.getArgument(1), false));

        var expected = CouponClaimReceipt.of(101L, true);
        assertEquals(expected, requests.accept(42L, "request"));
        assertEquals(expected, requests.accept(42L, "request"));

        verify(businessMetrics).recordCouponClaim();
        verify(metrics).record("accepted", 1);
        verify(metrics).record("delivered", 1);
        verify(metrics).record("key_reused", 1);
        verifyNoInteractions(ledger, snapshots, kafka, readAhead, publisher);
    }

    @ParameterizedTest
    @CsvSource({"true,true,true", "true,false,false", "false,true,false"})
    void onlyOptedInDirectSinglesWaitForOtherArrivals(boolean direct, boolean collect, boolean waits) throws Exception {
        var target = spy(batcher);
        var meters = new SimpleMeterRegistry();
        try {
            target.configureFirstRequest(collect, meters);
            target.configureLinger(12, meters);
            doReturn(12000000L).when(target).remainingBudget(anyLong());
            doReturn(false).when(target).awaitFill(any(), anyLong());
            var decision = new Acceptance(issue(true), true);
            if (direct) {
                ReflectionTestUtils.setField(target, "directWallet", wallet);
                when(wallet.accept(eq(42L), anyList())).thenReturn(List.of(new Outcome(decision, null)));
            } else {
                when(ledger.accept(42L, 7L, "request")).thenReturn(decision);
            }
            assertEquals(decision, target.accept(42L, 7L, "request", com.mall.common.exception.CouponClaimThrottledException::new));
            verify(metrics, waits ? org.mockito.Mockito.times(1) : never()).observeBatchWait(eq("linger_deadline"), anyLong());
            assertEquals(0, target.inflight());
            assertEquals(0, target.activeLaneCount());
        } finally {
            meters.close();
        }
    }

    @Test
    void lookupUsesCurrentBuyerAndPreservesMissingReceipt() {
        signInWithDirectWallet();
        var delivered = CouponClaimReceipt.of(101L, true);
        when(wallet.lookup(42L, 7L, "request")).thenReturn(delivered);

        assertEquals(delivered, requests.lookup(42L, "request"));
        UserContext.set(8L);
        assertNull(requests.lookup(42L, "request"));

        verify(wallet).lookup(42L, 7L, "request");
        verify(wallet).lookup(42L, 8L, "request");
        verifyNoInteractions(ledger, snapshots, kafka, readAhead, publisher);
    }

    @Test
    void rejectsUndeliveredDirectDecision() {
        signInWithDirectWallet();
        when(wallet.accept(eq(42L), anyList()))
                .thenReturn(List.of(new Outcome(new Acceptance(issue(false), true), null)));

        var failure = assertThrows(IllegalStateException.class, () -> requests.accept(42L, "request"));

        assertEquals("Direct receipt must be committed", failure.getMessage());
        verifyNoInteractions(ledger, snapshots, kafka, readAhead, publisher, businessMetrics);
    }

    @ParameterizedTest
    @CsvSource({
        "dev, true, github-hosted, 127.0.0.1, 1, 23406",
        "direct-wallet-trial, true, github-hosted, 127.0.0.1, 1, 23406",
        "dev+direct-wallet-trial+sharding, true, github-hosted, 127.0.0.1, 1, 23406",
        "dev+direct-wallet-trial, false, github-hosted, 127.0.0.1, 1, 23406",
        "dev+direct-wallet-trial, true, self-hosted, 127.0.0.1, 1, 23406",
        "dev+direct-wallet-trial, true, github-hosted, 0.0.0.0, 1, 23406",
        "dev+direct-wallet-trial, true, github-hosted, 127.0.0.1, 2, 23406",
        "dev+direct-wallet-trial, true, github-hosted, 127.0.0.1, 1, 3306"
    })
    void rejectsAnUnisolatedTrialBeforeAccessingTheDatabase(
            String profiles, String githubActions, String runner, String address, String buckets, int port)
            throws SQLException {
        var environment = new MockEnvironment()
                .withProperty("GITHUB_ACTIONS", githubActions)
                .withProperty("RUNNER_ENVIRONMENT", runner)
                .withProperty("server.address", address)
                .withProperty("mall.coupon.issue.bucket-count", buckets);
        environment.setActiveProfiles(profiles.split("[+]"));
        HikariDataSource pool = mock();
        when(pool.getJdbcUrl()).thenReturn("jdbc:mysql://127.0.0.1:" + port + "/mall_coupon");

        var failure = assertThrows(IllegalStateException.class,
                () -> batcher.configureDirectWallet(wallet, pool, environment));

        assertEquals("Direct wallet comparison requires its isolated single-database runner", failure.getMessage());
        assertNull(batcher.directWallet());
        verify(pool, never()).getConnection();
    }

    private void signInWithDirectWallet() {
        UserContext.set(7L);
        ReflectionTestUtils.setField(batcher, "directWallet", wallet);
        batcher.configureReadAhead(readAhead);
        requests.configureInitialPublisher(publisher);
    }

    private static List<Outcome> singletonOutcome(List<Request> batch, boolean created) {
        assertEquals(1, batch.size());
        assertEquals(7L, batch.get(0).buyer());
        assertEquals("request", batch.get(0).key());
        return List.of(new Outcome(new Acceptance(issue(true), created), null));
    }

    private static CouponIssue issue(boolean delivered) {
        return new CouponIssue(101L, 42L, 7L, null, "request", 1, "{}", "trace", 0, delivered);
    }
}
