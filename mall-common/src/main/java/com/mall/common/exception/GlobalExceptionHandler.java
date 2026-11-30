package com.mall.common.exception;

import com.mall.common.R;
import com.mall.common.ResultCode;
import jakarta.servlet.http.HttpServletRequest;
import jakarta.servlet.http.HttpServletResponse;
import lombok.extern.slf4j.Slf4j;
import org.springframework.http.converter.HttpMessageNotReadableException;
import org.springframework.validation.FieldError;
import org.springframework.web.bind.MethodArgumentNotValidException;
import org.springframework.web.bind.MissingServletRequestParameterException;
import org.springframework.web.bind.annotation.ExceptionHandler;
import org.springframework.web.bind.annotation.RestControllerAdvice;
import org.springframework.web.method.annotation.MethodArgumentTypeMismatchException;

import java.util.stream.Collectors;

/**
 * 全局异常处理：所有 Controller 只抛异常，不手动包装错误响应。
 */
@Slf4j
@RestControllerAdvice
public class GlobalExceptionHandler {

    private static final String BUSINESS_CODE_HEADER = "X-Mall-Business-Code";

    @ExceptionHandler(BizException.class)
    public R<Void> handleBizException(BizException e, HttpServletRequest request, HttpServletResponse response) {
        log.warn("业务异常 uri={} code={} msg={}", request.getRequestURI(), e.getCode(), e.getMessage());
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(e.getCode()));
        return R.fail(e.getCode(), e.getMessage());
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
            MethodArgumentTypeMismatchException.class,
            HttpMessageNotReadableException.class,
            IllegalArgumentException.class})
    public R<Void> handleParamException(Exception e, HttpServletResponse response) {
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.PARAM_ERROR.getCode()));
        return R.fail(ResultCode.PARAM_ERROR.getCode(), e.getMessage());
    }

    @ExceptionHandler(Exception.class)
    public R<Void> handleException(Exception e, HttpServletRequest request, HttpServletResponse response) {
        log.error("系统异常 uri={}", request.getRequestURI(), e);
        response.setHeader(BUSINESS_CODE_HEADER, Integer.toString(ResultCode.SYSTEM_ERROR.getCode()));
        return R.fail(ResultCode.SYSTEM_ERROR);
    }
}
