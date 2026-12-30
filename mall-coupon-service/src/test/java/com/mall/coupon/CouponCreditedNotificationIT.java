package com.mall.coupon;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.mall.common.R;
import com.mall.common.ResultCode;
import com.mall.common.constants.CommonConstant;
import com.mall.common.context.UserContext;
import com.mall.common.message.CouponCreditedEvent;
import com.mall.common.message.OrderQueryResult;
import com.mall.coupon.feign.OrderFeignClient;
import com.mall.coupon.service.impl.CouponIssueDelivery;
import com.mall.coupon.domain.dto.CouponTemplateCreateDTO;
import com.mall.coupon.domain.enums.CouponEnums;
import com.mall.coupon.job.CouponIssueRecoveryJob;
import com.mall.coupon.mapper.CouponCreditedEventMapper;
import com.mall.coupon.service.CouponTemplateService;
import com.mall.coupon.service.impl.CouponIssueLedger;
import io.micrometer.core.instrument.MeterRegistry;
import org.apache.kafka.clients.admin.Admin;
import org.apache.kafka.clients.admin.AdminClientConfig;
import org.apache.kafka.clients.producer.RecordMetadata;
import org.apache.kafka.common.TopicPartition;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.springframework.beans.factory.annotation.Autowired;
import org.springframework.beans.factory.annotation.Value;
import org.springframework.boot.test.autoconfigure.web.servlet.AutoConfigureMockMvc;
import org.springframework.boot.test.context.SpringBootTest;
import org.springframework.boot.test.mock.mockito.MockBean;
import org.springframework.jdbc.core.JdbcTemplate;
import org.springframework.kafka.config.KafkaListenerEndpointRegistry;
import org.springframework.kafka.core.KafkaTemplate;
import org.springframework.test.annotation.DirtiesContext;
import org.springframework.test.context.ActiveProfiles;
import org.springframework.test.context.DynamicPropertyRegistry;
import org.springframework.test.context.DynamicPropertySource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.MvcResult;
import org.springframework.test.web.servlet.request.MockHttpServletRequestBuilder;

import java.math.BigDecimal;
import java.sql.Timestamp;
import java.time.Duration;
import java.time.LocalDateTime;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

import static org.awaitility.Awaitility.await;
import static org.mockito.Mockito.when;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.asyncDispatch;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.request;

@SpringBootTest(classes = CouponServiceApplication.class, properties = {
        "mall.coupon.issue.local-dispatch.enabled=true",
        "mall.coupon.issue.credited-events.enabled=true",
        "mall.coupon.issue.await-delivery=true",
        "mall.coupon.issue.bucket-count=4",
        "mall.coupon.issue.local-dispatch.workers=4",
        "mall.coupon.issue.local-dispatch.batch-size=4",
        "mall.coupon.issue-recovery-ms=600000",
        "spring.kafka.listener.auto-startup=false",
        "mall.kafka.refund.auto-startup=false"
})
@AutoConfigureMockMvc
@ActiveProfiles("local")
@Tag("container-integration")
@DirtiesContext(classMode = DirtiesContext.ClassMode.AFTER_CLASS)
class CouponCreditedNotificationIT {
    private static final String NOTICE_GROUP = "coupon-credit-inbox-v1";
    private static final String CLAIM_PATH = "/api/coupon/claim/{template}";
    private static final Duration DEADLINE = Duration.ofSeconds(45);
    private static final long FIRST_BUYER = 740040;
    private static final int STOCK = 13;

    @DynamicPropertySource
    static void registerProps(DynamicPropertyRegistry registry) {
        CouponServiceIntegrationIT.registerCreditedProps(registry);
    }

    @Autowired
    private MockMvc http;

    @Autowired
    private ObjectMapper json;

    @Autowired
    private JdbcTemplate jdbc;

    @Autowired
    private CouponTemplateService templates;

    @Autowired
    private CouponIssueLedger ledger;

    @Autowired
    private CouponIssueRecoveryJob recovery;

    @Autowired
    private CouponCreditedEventMapper eventMapper;

    @MockBean
    private OrderFeignClient orders;

    @Autowired
    private CouponIssueDelivery delivery;

    @Autowired
    private KafkaListenerEndpointRegistry listeners;

    @Autowired
    private KafkaTemplate<String, Object> kafka;

    @Autowired
    private MeterRegistry meters;

    @Value("${spring.kafka.bootstrap-servers}")
    private String bootstrap;

    @Test
    void creditedNotificationSurvivesReplay() throws Exception {
        var noticeListener = listeners.getListenerContainers().stream()
                .filter(listener -> NOTICE_GROUP.equals(listener.getGroupId())).findFirst().orElseThrow();
        noticeListener.start();
        long template = publishTemplate(STOCK);
        var firstRequests = issueConcurrently(template);
        await().atMost(DEADLINE).untilAsserted(() -> assertEquals(12, acknowledged(template)));
        var filled = new Bucket(3, 3, 3);
        assertEquals(List.of(new Bucket(4, 3, 3), filled, filled, filled), buckets(template));

        var tail = buyer(FIRST_BUYER + 13);
        var waiting = http.perform(claimRequest(template, tail).param("awaitDelivery", "true"))
                .andExpect(request().asyncStarted()).andReturn();
        waiting.getAsyncResult(DEADLINE.toMillis());
        long tailClaim = claimId(http.perform(asyncDispatch(waiting)).andExpect(jsonPath("$.code").value(0)).andReturn());
        await().atMost(DEADLINE).untilAsserted(() -> {
            assertEquals(STOCK, acknowledged(template));
            assertEquals(STOCK, count("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=?", template));
        });
        var claims = new ArrayList<>(firstRequests);
        claims.add(new Issued(tail, tailClaim));
        assertEquals(STOCK, claims.stream().map(Issued::claimId).distinct().count());
        for (var row : claims) {
            var observed = notice(row.claimId());
            assertEquals(row.claimId(), observed.claimId());
            assertEquals(row.buyer().id(), observed.userId());
            assertEquals(template, observed.templateId());
        }
        assertEquals(List.of(filled, new Bucket(4, 4, 4), filled, filled), buckets(template));
        assertEquals(STOCK, count("SELECT received FROM coupon_template WHERE id=?", template));
        assertEquals(STOCK, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
        assertEquals(STOCK, count("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=? AND attempts=0", template));
        assertEquals(STOCK, meters.get("mall.coupon.issue.local.dispatch.batch").summary().totalAmount());

        assertEquals(tailClaim, claimId(http.perform(claimRequest(template, tail))
                .andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.state").value("DELIVERED")).andReturn()));
        http.perform(claimRequest(template, buyer(FIRST_BUYER + 16)))
                .andExpect(jsonPath("$.code").value(ResultCode.COUPON_SOLD_OUT.getCode()));
        var expedited = http.perform(post(CLAIM_PATH + "/expedite", template)
                        .header("Authorization", tail.authorization()).header("Idempotency-Key", tail.key())
                        .param("preferReceipt", "true").param("orderId", "credited-replay"))
                .andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.state").value("DELIVERED")).andReturn();
        assertEquals(tailClaim, claimId(expedited));

        http.perform(get("/api/coupon/credits").header("Authorization", tail.authorization()))
                .andExpect(jsonPath("$.code").value(0)).andExpect(jsonPath("$.data.length()").value(1))
                .andExpect(jsonPath("$.data[0].claimId").value(Long.toString(tailClaim)))
                .andExpect(jsonPath("$.data[0].templateId").value(Long.toString(template)));
        http.perform(get("/api/coupon/credits").header("Authorization", tail.authorization()).param("before", Long.toString(tailClaim)))
                .andExpect(jsonPath("$.data.length()").value(0));
        http.perform(get("/api/coupon/credits").header("Authorization", buyer(FIRST_BUYER + 20).authorization()))
                .andExpect(jsonPath("$.data.length()").value(0));
        http.perform(get("/api/coupon/credits/templates/{template}/count", template).header("Authorization", tail.authorization()))
                .andExpect(jsonPath("$.code").value(ResultCode.FORBIDDEN.getCode()));
        var original = notice(tailClaim);
        sendDuplicate(tailClaim);
        var repeated = sendDuplicate(tailClaim);
        try (var admin = Admin.create(Map.of(AdminClientConfig.BOOTSTRAP_SERVERS_CONFIG, bootstrap))) {
            await().atMost(DEADLINE).untilAsserted(() -> assertConsumed(admin, repeated));
        }
        assertEquals(original, notice(tailClaim));
        assertEquals(STOCK, count("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=?", template));
        assertEquals(STOCK, acknowledged(template));
        assertEquals(STOCK, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
    }

    @Test
    void pendingExpediteValidatesOrderOwnerAndLateDeliveryKeepsOneNotice() throws Exception {
        listeners.getListenerContainers().stream().filter(listener -> NOTICE_GROUP.equals(listener.getGroupId()))
                .findFirst().orElseThrow().start();
        long template = publishTemplate(4);
        var buyer = buyer(FIRST_BUYER + 30);
        var original = ledger.acceptBucket(template, Math.floorMod(buyer.id(), 4),
                new CouponIssueLedger.Request(buyer.id(), buyer.key(), "pending-expedite")).issue();
        var order = new OrderQueryResult();
        order.setOrderId("expedite-42");
        order.setUserId(buyer.id() + 1);
        order.setStatus(0);
        order.setTotalAmount(BigDecimal.TEN);
        when(orders.getOrder(order.getOrderId(), buyer.id())).thenReturn(R.ok(order));
        http.perform(expedite(template, buyer, order.getOrderId()))
                .andExpect(jsonPath("$.code").value(ResultCode.NOT_FOUND.getCode()));
        assertEquals(0, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
        order.setUserId(buyer.id());
        var reply = http.perform(expedite(template, buyer, order.getOrderId()))
                .andExpect(jsonPath("$.code").value(0)).andReturn();
        assertEquals(original.claimId(), claimId(reply));
        await().atMost(DEADLINE).untilAsserted(() -> {
            assertEquals(1, acknowledged(template));
            assertEquals(1, count("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=?", template));
        });
        delivery.recover(List.of(original));
        assertEquals(1, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
        assertEquals(1, count("SELECT received FROM coupon_template WHERE id=?", template));
        assertEquals(1, acknowledged(template));
        assertEquals(buyer.id(), notice(original.claimId()).userId());
    }

    private MockHttpServletRequestBuilder expedite(long template, Buyer buyer, String orderId) {
        return post(CLAIM_PATH + "/expedite", template)
                .header("Authorization", buyer.authorization()).header("Idempotency-Key", buyer.key())
                .param("preferReceipt", "true").param("orderId", orderId);
    }

    @Test
    void recoverySweepDeliversAnAcceptedClaimAfterTheInitialHandoffIsLost() throws Exception {
        listeners.getListenerContainers().stream().filter(listener -> NOTICE_GROUP.equals(listener.getGroupId()))
                .findFirst().orElseThrow().start();
        long template = publishTemplate(4);
        var buyer = buyer(FIRST_BUYER);
        var accepted = ledger.acceptBucket(template, Math.floorMod(buyer.id(), 4),
                new CouponIssueLedger.Request(buyer.id(), buyer.key(), "credited-recovery"));
        assertTrue(accepted.created());
        long claim = accepted.issue().claimId();
        assertEquals(0, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
        assertEquals(1, jdbc.update("UPDATE coupon_claim_issue SET retry_at=accepted_at WHERE claim_id=? AND delivered_at IS NULL", claim));
        recovery.retry();

        await().atMost(DEADLINE).untilAsserted(() -> {
            assertEquals(1, acknowledged(template));
            assertEquals(1, count("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=?", template));
        });
        assertEquals(1, count("SELECT COUNT(*) FROM coupon_claim_issue WHERE template_id=? AND attempts>0", template));
        assertEquals(1, count("SELECT COUNT(*) FROM user_coupon WHERE template_id=?", template));
        assertEquals(1, count("SELECT received FROM coupon_template WHERE id=?", template));
        var originalNotice = notice(claim);
        assertEquals(claim, originalNotice.claimId());
        String expired = java.util.UUID.randomUUID().toString();
        String current = java.util.UUID.randomUUID().toString();
        assertEquals(1, jdbc.update("""
                UPDATE coupon_claim_issue SET credited_event_sent_at=NULL,
                  credited_event_due_at=TIMESTAMPADD(MINUTE,5,CURRENT_TIMESTAMP(3)),
                  credited_event_lease_token=? WHERE claim_id=? AND delivered_at IS NOT NULL
                """, current, claim));
        assertEquals(0, eventMapper.markSent(expired, List.of(claim)));
        assertEquals(0, eventMapper.retry(expired, List.of(claim)));
        assertEquals(0, acknowledged(template));
        assertEquals(1, jdbc.update("""
                UPDATE coupon_claim_issue SET credited_event_due_at=TIMESTAMPADD(SECOND,-1,CURRENT_TIMESTAMP(3))
                WHERE claim_id=? AND credited_event_lease_token=?
                """, claim, current));
        await().atMost(DEADLINE).untilAsserted(() -> assertEquals(1, acknowledged(template)));
        assertEquals(0, eventMapper.markSent(current, List.of(claim)));
        assertEquals(originalNotice, notice(claim));
        assertEquals(1, count("SELECT COUNT(*) FROM coupon_credit_notice WHERE template_id=?", template));
        assertEquals(1, count("SELECT received FROM coupon_template WHERE id=?", template));
        assertEquals(buyer.id(), notice(claim).userId());
        assertEquals(template, notice(claim).templateId());
    }

    private long publishTemplate(int total) {
        var now = LocalDateTime.now();
        var request = new CouponTemplateCreateDTO();
        request.setName("credited-notification-it");
        request.setType(CouponEnums.TYPE_FIXED);
        request.setDiscountValue(BigDecimal.ONE);
        request.setTotal(total);
        request.setStartTime(now.minusHours(1));
        request.setEndTime(now.plusDays(1));
        UserContext.set(1L, CommonConstant.ROLE_ADMIN);
        try {
            long template = templates.create(request, null);
            templates.publish(template);
            return template;
        } finally {
            UserContext.clear();
        }
    }

    private List<Issued> issueConcurrently(long template) throws Exception {
        var buyers = new ArrayList<Buyer>();
        for (int i = 0; i < 12; i++) {
            buyers.add(buyer(FIRST_BUYER + i));
        }
        var pending = new ArrayList<Future<Issued>>();
        var results = new ArrayList<Issued>();
        var pool = Executors.newFixedThreadPool(4);
        try {
            for (var buyer : buyers) {
                pending.add(pool.submit(() -> new Issued(buyer, claimId(http.perform(claimRequest(template, buyer))
                        .andExpect(jsonPath("$.code").value(0)).andReturn()))));
            }
            for (var result : pending) {
                results.add(result.get(DEADLINE.toSeconds(), TimeUnit.SECONDS));
            }
            return results;
        } finally {
            pool.shutdownNow();
        }
    }

    private Buyer buyer(long id) throws Exception {
        MvcResult login = http.perform(get("/api/auth/token").param("userId", Long.toString(id)).param("role", "USER"))
                .andExpect(jsonPath("$.code").value(0)).andReturn();
        return new Buyer(id, "Bearer " + body(login).path("data").asText(), "credit-" + id);
    }

    private static MockHttpServletRequestBuilder claimRequest(long template, Buyer buyer) {
        return post(CLAIM_PATH + "/requests", template)
                .header("Authorization", buyer.authorization()).header("Idempotency-Key", buyer.key());
    }

    private long claimId(MvcResult result) throws Exception {
        var data = body(result).path("data");
        assertEquals(data.path("claimId").asText(), data.path("userCouponId").asText());
        assertTrue(data.path("claimId").isTextual());
        return Long.parseLong(data.path("claimId").asText());
    }

    private JsonNode body(MvcResult result) throws Exception {
        return json.readTree(result.getResponse().getContentAsString());
    }

    private long acknowledged(long template) {
        return count("""
                SELECT COUNT(*) FROM coupon_claim_issue
                WHERE template_id=? AND delivered_at IS NOT NULL AND credited_event_sent_at IS NOT NULL
                  AND credited_event_due_at IS NULL AND credited_event_lease_token IS NULL
                """, template);
    }

    private int count(String sql, long template) {
        return jdbc.queryForObject(sql, Integer.class, template);
    }

    private List<Bucket> buckets(long template) {
        return jdbc.query("SELECT quota,issued,confirmed FROM coupon_template_bucket WHERE template_id=? ORDER BY bucket_id",
                (row, index) -> new Bucket(row.getInt(1), row.getInt(2), row.getInt(3)), template);
    }

    private Notice notice(long id) {
        return jdbc.queryForObject("SELECT claim_id,user_id,template_id,created_at FROM coupon_credit_notice WHERE claim_id=?",
                (row, index) -> new Notice(row.getLong(1), row.getLong(2), row.getLong(3), row.getTimestamp(4)), id);
    }

    private RecordMetadata sendDuplicate(long claim) throws Exception {
        return kafka.send(CommonConstant.MQ_TOPIC_COUPON_CREDITED, Long.toString(claim), new CouponCreditedEvent(claim))
                .get(DEADLINE.toSeconds(), TimeUnit.SECONDS).getRecordMetadata();
    }

    private static void assertConsumed(Admin admin, RecordMetadata sent) throws Exception {
        var offsets = admin.listConsumerGroupOffsets(NOTICE_GROUP).partitionsToOffsetAndMetadata().get(3, TimeUnit.SECONDS);
        var committed = offsets.get(new TopicPartition(sent.topic(), sent.partition()));
        assertNotNull(committed);
        assertTrue(committed.offset() > sent.offset());
    }

    private record Buyer(long id, String authorization, String key) { }

    private record Issued(Buyer buyer, long claimId) { }

    private record Bucket(int quota, int issued, int confirmed) { }

    private record Notice(long claimId, long userId, long templateId, Timestamp createdAt) { }
}
