package com.mall.common.exception;

import com.mall.common.R;
import com.mall.common.ResultCode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.dao.DataAccessException;
import org.springframework.http.HttpStatus;
import org.springframework.http.ResponseEntity;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.transaction.CannotCreateTransactionException;
import org.springframework.transaction.TransactionSystemException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingRequestHeaderException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;
import org.springframework.web.servlet.HandlerMapping;

import java.util.Set;
import java.util.stream.Collectors;

/**
 * 全局异常处理：所有 Controller 只抛异常，不手动包装错误响应。
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final String BUSINESS_CODE_HEADER = "X-Mall-Business-Code";
    private static final String SECKILL_BUY_PATTERN = "/api/seckill/{activityId}/buy";
    private static final Set<Integer> COUNTED_SECKILL_REJECTIONS = Set.of(
            ResultCode.SECKILL_SOLD_OUT.getCode(),
            ResultCode.SECKILL_DUPLICATE.getCode(),
            ResultCode.TOO_MANY_REQUESTS.getCode());

    @ExceptionHandler(BizException.class)
    public R<Void> handleBizException(BizException e, HttpServletRequest request, HttpServletResponse response) {
        if (e.getCause() != null || !isCountedRejection(e, request)) {
            log.warn("业务异常 uri={} code={} msg={}", request.getRequestURI(), e.getCode(), e.getMessage(), e.getCause());
        }
        if (e.getCode() == ResultCode.SYSTEM_ERROR.getCode()) {
            response.setStatus(HttpStatus.INTERNAL_SERVER_ERROR.value());
        } else if (e.getCode() == ResultCode.MQ_SEND_FAILED.getCode() || e instanceof AdmissionBackpressureException) {
            response.setStatus(HttpStatus.SERVICE_UNAVAILABLE.value());
        }
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(e.getCode()));
        return R.fail(e.getCode(), e.getMessage());
    }

    private static boolean isCountedRejection(BizException failure, HttpServletRequest request) {
        return failure instanceof AdmissionBackpressureException
                || failure instanceof CouponClaimThrottledException
                || failure.getCode() == ResultCode.DUPLICATE_SUBMIT.getCode()
                || COUNTED_SECKILL_REJECTIONS.contains(failure.getCode())
                && SECKILL_BUY_PATTERN.equals(request.getAttribute(HandlerMapping.BEST_MATCHING_PATTERN_ATTRIBUTE));
    }

    @ExceptionHandler(MethodArgumentNotValidException.class)
    public R<Void> handleValidException(MethodArgumentNotValidException e, HttpServletResponse response) {
        String msg = e.getBindingResult().getFieldErrors().stream()
                .map(FieldError::getDefaultMessage)
                .collect(Collectors.joining("; "));
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.PARAM_ERROR.getCode()));
        return R.fail(ResultCode.PARAM_ERROR.getCode(), msg);
    }

    @ExceptionHandler({MissingServletRequestParameterException.class,
            MissingRequestHeaderException.class,
            MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class,
            IllegalArgumentException.class})
    public R<Void> handleParamException(Exception e, HttpServletResponse response) {
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.PARAM_ERROR.getCode()));
        if (e instanceof HttpMessageNotReadableException || e instanceof MethodArgumentTypeMismatchException) {
            return R.fail(ResultCode.PARAM_ERROR);
        }
        return R.fail(ResultCode.PARAM_ERROR.getCode(), e.getMessage());
    }

    @ExceptionHandler({DataAccessException.class, CannotCreateTransactionException.class, TransactionSystemException.class})
    public ResponseEntity<R<Void>> handleDataAccessException(RuntimeException e, HttpServletRequest request) {
        log.error("存储异常 uri={}", request.getRequestURI(), e);
        return ResponseEntity.status(HttpStatus.SERVICE_UNAVAILABLE)
                .header(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.SYSTEM_ERROR.getCode()))
                .body(R.fail(ResultCode.SYSTEM_ERROR));
    }

    @ExceptionHandler(Exception.class)
    public R<Void> handleException(Exception e, HttpServletRequest request, HttpServletResponse response) {
        log.error("系统异常 uri={}", request.getRequestURI(), e);
        response.setStatus(HttpStatus.INTERNAL_SERVER_ERROR.value());
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.SYSTEM_ERROR.getCode()));
        return R.fail(ResultCode.SYSTEM_ERROR);
    }
}
