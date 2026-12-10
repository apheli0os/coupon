package com.mall.seckill.domain.validation;

import com.mall.common.ResultCode;
import com.mall.common.exception.BizException;

import java.util.regex.Pattern;

public final class ProductCode {

    public static final String WRITE_PATTERN = "(?sU).*[^\\s\\p{javaWhitespace}]";
    public static final String WRITE_ERROR = "商品编码不能为空或以空白字符结尾";
    private static final Pattern WRITABLE = Pattern.compile(WRITE_PATTERN);

    private ProductCode() {
    }

    public static void requireWritable(String code) {
        if (code == null || !WRITABLE.matcher(code).matches()) {
            throw new BizException(ResultCode.PARAM_ERROR, WRITE_ERROR);
        }
    }
}
