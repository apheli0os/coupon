package com.mall.seckill.domain.vo;

import com.mall.seckill.domain.entity.SeckillActivity;

import java.util.List;

public record SeckillActivityPage(List<SeckillActivity> records, Long nextCursor) { }
