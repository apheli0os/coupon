package com.mall.common.exception;

import ch.qos.logback.classic.Level;
import ch.qos.logback.classic.Logger;
import ch.qos.logback.classic.spi.ILoggingEvent;
import ch.qos.logback.core.read.ListAppender;
import com.mall.common.ResultCode;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.slf4j.LoggerFactory;
import org.springframework.dao.DataAccessResourceFailureException;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.mock.http.MockHttpInputMessage;
import org.springframework.mock.web.MockHttpServletRequest;
import org.springframework.mock.web.MockHttpServletResponse;
import org.springframework.test.web.servlet.setup.MockMvcBuilders;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestHeader;
import org.springframework.web.bind.annotation.RestController;
import org.springframework.web.servlet.HandlerMapping;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.get;
import static org.springframework.test.web.servlet.request.MockMvcRequestBuilders.post;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.header;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.jsonPath;
import static org.springframework.test.web.servlet.result.MockMvcResultMatchers.status;

class GlobalExceptionHandlerTest {
    @Test
    void parameterBindingDoesNotEchoRequestContent() {
        var error = new HttpMessageNotReadableException("unreadable delta: original-request", new MockHttpInputMessage(new byte[0]));
        var response = new MockHttpServletResponse();
        var reply = new GlobalExceptionHandler().handleParamException(error, response);
        assertEquals(400, reply.getCode());
        assertEquals(ResultCode.PARAM_ERROR.getMessage(), reply.getMessage());
        assertEquals("400", response.getHeader("X-Mall-Business-Code"));
    }

    private static final String BUY = "/api/seckill/42/buy";
    private static final String BUSINESS_CODE_HEADER = "X-Mall-Business-Code";
    private final GlobalExceptionHandler handler = new GlobalExceptionHandler();
    private final Logger logger = (Logger) LoggerFactory.getLogger(GlobalExceptionHandler.class);
    private final ListAppender<ILoggingEvent> captured = new ListAppender<>();
    private final MockHttpServletRequest request = new MockHttpServletRequest("POST", BUY);
    private final MockHttpServletResponse response = new MockHttpServletResponse();

    @BeforeEach
    void attachLogCapture() {
        captured.start();
        logger.addAppender(captured);
        request.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/seckill/{activityId}/buy");
    }

    @AfterEach
    void detachLogCapture() {
        logger.detachAppender(captured);
        captured.stop();
    }

    @ParameterizedTest
    @EnumSource(value = ResultCode.class, names = {"SECKILL_SOLD_OUT", "SECKILL_DUPLICATE", "TOO_MANY_REQUESTS", "DUPLICATE_SUBMIT"})
    void countedRejectionsKeepTheirResponseWithoutPerRequestLogs(ResultCode code) {
        var result = handler.handleBizException(new BizException(code), request, response);

        assertEquals(code.getCode(), result.getCode());
        assertEquals(code.getMessage(), result.getMessage());
        assertEquals(Integer.toString(code.getCode()), response.getHeader(BUSINESS_CODE_HEADER));
        assertTrue(captured.list.isEmpty());
    }

    @Test
    void countedCouponThrottlesHaveTheSameResponseAndRetainUnexpectedExceptions() {
        request.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/coupon/claim/{templateId}/requests");
        var throttle = new CouponClaimThrottledException();
        assertEquals(429, handler.handleBizException(throttle, request, response).getCode());
        assertEquals("429", response.getHeader(BUSINESS_CODE_HEADER));
        assertTrue(captured.list.isEmpty());
        handler.handleBizException(new BizException(ResultCode.TOO_MANY_REQUESTS), request, response);
        throttle.initCause(new IllegalStateException("unexpected"));
        handler.handleBizException(throttle, request, response);
        assertEquals(2, captured.list.size());
    }

    @Test
    void onlyMeteredBackpressureSkipsPerRequestWarningsForBusyResponses() {
        var rejection = new AdmissionBackpressureException();
        var result = handler.handleBizException(rejection, request, response);

        assertEquals(2006, result.getCode());
        assertEquals(rejection.getMessage(), result.getMessage());
        assertEquals("2006", response.getHeader(BUSINESS_CODE_HEADER));
        assertTrue(captured.list.isEmpty());

        handler.handleBizException(new BizException(ResultCode.SECKILL_SYSTEM_BUSY), request, response);
        rejection.initCause(new IllegalStateException("unexpected cause"));
        handler.handleBizException(rejection, request, response);
        assertEquals(2, captured.list.size());
        assertEquals("unexpected cause", captured.list.get(1).getThrowableProxy().getMessage());
    }

    @Test
    void mvcMatchesTheBuyRouteForBothReceiptVersions() throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(new SoldOutBuyController()).setControllerAdvice(handler).build();
        for (String url : new String[]{BUY, BUY + "?receiptVersion=2"}) {
            mvc.perform(post(url)).andExpect(status().isOk())
                    .andExpect(header().string(BUSINESS_CODE_HEADER, "2004"))
                    .andExpect(jsonPath("$.code").value(2004));
        }
        assertTrue(captured.list.isEmpty());
    }

    @Test
    void anUnmeteredSkuRejectionWithTheSameCodeStillWarns() {
        request.setRequestURI("/api/seckill/skus/example/purchases");
        request.setAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE, "/api/seckill/skus/{code}/purchases");
        handler.handleBizException(new BizException(ResultCode.SECKILL_SOLD_OUT), request, response);

        assertEquals(1, captured.list.size());
        assertEquals(Level.WARN, captured.list.get(0).getLevel());
    }

    @Test
    void unknownBusinessCodesStillWarnWithRequestContext() {
        var result = handler.handleBizException(new BizException(9876, "unrecognized failure"), request, response);

        assertEquals(9876, result.getCode());
        assertEquals("9876", response.getHeader(BUSINESS_CODE_HEADER));
        assertEquals(1, captured.list.size());
        assertEquals(Level.WARN, captured.list.get(0).getLevel());
        assertTrue(captured.list.get(0).getFormattedMessage().contains(BUY));
        assertTrue(captured.list.get(0).getFormattedMessage().contains("9876"));
    }

    @Test
    void aCountedBusinessCodeWithAnUnexpectedCauseKeepsTheCauseStack() {
        var failure = new BizException(ResultCode.SECKILL_SOLD_OUT);
        failure.initCause(new IllegalStateException("storage failure"));

        handler.handleBizException(failure, request, response);

        assertEquals(1, captured.list.size());
        var event = captured.list.get(0);
        assertEquals(Level.WARN, event.getLevel());
        assertEquals("storage failure", event.getThrowableProxy().getMessage());
        assertTrue(event.getThrowableProxy().getStackTraceElementProxyArray().length > 0);
    }

    @Test
    void unhandledExceptionsStillLogTheErrorStack() {
        var result = handler.handleException(new IllegalStateException("unexpected"), request, response);

        assertEquals(ResultCode.SYSTEM_ERROR.getCode(), result.getCode());
        assertEquals("500", response.getHeader(BUSINESS_CODE_HEADER));
        assertEquals(1, captured.list.size());
        var event = captured.list.get(0);
        assertEquals(Level.ERROR, event.getLevel());
        assertEquals("unexpected", event.getThrowableProxy().getMessage());
        assertTrue(event.getThrowableProxy().getStackTraceElementProxyArray().length > 0);
    }

    @Test
    void databaseAndTransactionFailuresSignalServiceUnavailableToTheGateway() throws Exception {
        for (RuntimeException failure : new RuntimeException[]{
                new DataAccessResourceFailureException("database unreachable"),
                new CannotCreateTransactionException("connection unavailable"),
                new TransactionSystemException("commit outcome unknown")}) {
            var mvc = MockMvcBuilders.standaloneSetup(new ReceiptController(failure)).setControllerAdvice(handler).build();
            mvc.perform(get("/api/seckill/42/receipt").header("Idempotency-Key", "original"))
                    .andExpect(status().isServiceUnavailable())
                    .andExpect(header().string(BUSINESS_CODE_HEADER, "500"))
                    .andExpect(jsonPath("$.code").value(500));
        }
        assertEquals(3, captured.list.size());
    }

    @Test
    void missingReceiptHeaderReturnsParameterErrorWithoutAnErrorLog() throws Exception {
        var mvc = MockMvcBuilders.standaloneSetup(new ReceiptController(new IllegalStateException("header was required")))
                .setControllerAdvice(handler).build();
        mvc.perform(get("/api/seckill/42/receipt"))
                .andExpect(status().isOk())
                .andExpect(header().string(BUSINESS_CODE_HEADER, "400"))
                .andExpect(jsonPath("$.code").value(400));
        assertTrue(captured.list.isEmpty());
    }

    @Test
    void circuitBreakerSeesInfrastructureFailuresAndBodyStillSupportsReceiptRecovery() throws Exception {
        var failures = new RuntimeException[]{new IllegalStateException("broken"), new BizException(ResultCode.SYSTEM_ERROR),
                new BizException(ResultCode.MQ_SEND_FAILED), new AdmissionBackpressureException(),
                AdmissionBackpressureException.replayUnavailable(), new BizException(ResultCode.SECKILL_SYSTEM_BUSY)};
        int[] statusCodes = {500, 500, 503, 503, 503, 200};
        int[] businessCodes = {500, 500, 9002, 2006, 2006, 2006};
        for (int i = 0; i < failures.length; i++) {
            var mvc = MockMvcBuilders.standaloneSetup(new ReceiptController(failures[i])).setControllerAdvice(handler).build();
            mvc.perform(get("/api/seckill/42/receipt").header("Idempotency-Key", "original"))
                    .andExpect(status().is(statusCodes[i]))
                    .andExpect(header().string(BUSINESS_CODE_HEADER, Integer.toString(businessCodes[i])))
                    .andExpect(jsonPath("$.code").value(businessCodes[i]))
                    .andExpect(jsonPath("$.admission").doesNotExist());
        }
    }

    @RestController
    record ReceiptController(RuntimeException failure) {
        @GetMapping("/api/seckill/{activityId}/receipt")
        void receipt(@RequestHeader("Idempotency-Key") String requestId) {
            throw failure;
        }
    }

    @RestController
    static class SoldOutBuyController {
        @PostMapping("/api/seckill/{activityId}/buy")
        void buy() {
            throw new BizException(ResultCode.SECKILL_SOLD_OUT);
        }
    }
}
