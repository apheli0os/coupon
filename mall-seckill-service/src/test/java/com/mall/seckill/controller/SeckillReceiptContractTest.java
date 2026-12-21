package com.mall.seckill.controller;

import com.mall.common.exception.GlobalExceptionHandler;
import com.mall.seckill.domain.vo.SeckillReceipt;
import com.mall.seckill.service.SeckillService;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import org.springframework.test.web.servlet.MockMvc;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;

import static com.mall.seckill.domain.vo.SeckillReceipt.State.DURABLY_ACCEPTED;
import static com.mall.seckill.domain.vo.SeckillReceipt.State.PROVISIONAL;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verifyNoInteractions;
import static org.mockito.Mockito.when;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class SeckillReceiptContractTest {
    private static final String BUY = "/api/seckill/42/buy";
    private static final String RECEIPT = "/api/seckill/42/receipt";
    private static final String KEY = "Idempotency-Key";
    private static final String ORDER = "9007199254740993";
    private final SeckillService service = mock(SeckillService.class);
    private final MockMvc mvc = MockMvcBuilders.standaloneSetup(new SeckillController(service))
            .setControllerAdvice(new GlobalExceptionHandler()).build();

    @Test
    void legacyEndpointsKeepReturningTheStringReceipt() throws Exception {
        when(service.seckill(42L, "key")).thenReturn(ORDER);
        when(service.findReceipt(42L, "key")).thenReturn(ORDER);

        mvc.perform(post(BUY).header(KEY, "key")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data").value(ORDER));
        mvc.perform(get(RECEIPT).header(KEY, "key")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data").value(ORDER));
        mvc.perform(post(BUY).param("receiptVersion", "1").header(KEY, "key")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data").value(ORDER));
        mvc.perform(get(RECEIPT).param("receiptVersion", "1").header(KEY, "key")).andExpect(status().isOk())
                .andExpect(jsonPath("$.data").value(ORDER));
    }

    @Test
    void typedReceiptsMarkProvisionalSubmissionAndSameKeyLookup() throws Exception {
        var receipt = new SeckillReceipt(ORDER, PROVISIONAL);
        when(service.purchase(42L, "key")).thenReturn(receipt);
        when(service.lookupReceipt(42L, "key")).thenReturn(receipt);

        mvc.perform(post(BUY).param("receiptVersion", "2").header(KEY, "key"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.data.orderId").value(ORDER))
                .andExpect(jsonPath("$.data.state").value("PROVISIONAL"));
        mvc.perform(get(RECEIPT).param("receiptVersion", "2").header(KEY, "key"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.orderId").value(ORDER))
                .andExpect(jsonPath("$.data.state").value("PROVISIONAL"));
    }

    @Test
    void typedPurchaseReturnsOkForDurableAcceptance() throws Exception {
        when(service.purchase(42L, "key")).thenReturn(new SeckillReceipt(ORDER, DURABLY_ACCEPTED));

        mvc.perform(post(BUY).param("receiptVersion", "2").header(KEY, "key"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.state").value("DURABLY_ACCEPTED"));
    }

    @Test
    void typedPurchaseReturnsOkForKafkaDurableAcceptedAndAcceptedForPendingConfirmation() throws Exception {
        when(service.purchase(42L, "k-ok")).thenReturn(SeckillReceipt.kafkaDurableAccepted(ORDER, 1, 77L, "1:1:1"));
        when(service.purchase(42L, "k-pend")).thenReturn(SeckillReceipt.pendingConfirmation(ORDER));

        mvc.perform(post(BUY).param("receiptVersion", "2").header(KEY, "k-ok"))
                .andExpect(status().isOk())
                .andExpect(jsonPath("$.data.state").value("KAFKA_DURABLE_ACCEPTED"))
                .andExpect(jsonPath("$.data.partition").value(1))
                .andExpect(jsonPath("$.data.offset").value(77));
        mvc.perform(post(BUY).param("receiptVersion", "2").header(KEY, "k-pend"))
                .andExpect(status().isAccepted())
                .andExpect(jsonPath("$.data.state").value("PENDING_CONFIRMATION"));
    }

    @ParameterizedTest
    @ValueSource(strings = {"3", "", "02", " 2", "1,2"})
    void rejectsUnsupportedVersionsBeforeInvokingEitherContract(String version) throws Exception {
        mvc.perform(post(BUY).param("receiptVersion", version).header(KEY, "key"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(400));
        mvc.perform(get(RECEIPT).param("receiptVersion", version).header(KEY, "key"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(400));
        verifyNoInteractions(service);
    }

    @Test
    void rejectsRepeatedVersions() throws Exception {
        mvc.perform(post(BUY).param("receiptVersion", "2", "3").header(KEY, "key"))
                .andExpect(status().isOk()).andExpect(jsonPath("$.code").value(400));
        verifyNoInteractions(service);
    }
}
