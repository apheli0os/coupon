package com.mall.order.controller;

import com.mall.common.R;
import com.mall.common.context.UserContext;
import com.mall.order.service.OrderExportService;
import lombok.RequiredArgsConstructor;
import org.springframework.format.annotation.DateTimeFormat;
import org.springframework.http.CacheControl;
import org.springframework.http.MediaType;
import org.springframework.http.ResponseEntity;
import org.springframework.web.bind.annotation.DeleteMapping;
import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.PostMapping;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RequestParam;
import org.springframework.web.bind.annotation.RestController;

import java.io.IOException;
import java.time.LocalDateTime;
import java.util.UUID;

@RestController
@RequestMapping("/api/orders/admin/exports")
@RequiredArgsConstructor
public class OrderExportController {

    private final OrderExportService exports;

    @PostMapping
    public R<OrderExportService.Snapshot> start(
            @RequestParam(required = false) Integer status,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime fromTime,
            @RequestParam(required = false) @DateTimeFormat(iso = DateTimeFormat.ISO.DATE_TIME) LocalDateTime untilTime) throws IOException {
        return R.ok(exports.start(UserContext.requireAdmin(), status, fromTime, untilTime));
    }

    @GetMapping("/{id}")
    public R<OrderExportService.Snapshot> status(@PathVariable UUID id) throws IOException {
        return R.ok(exports.status(UserContext.requireAdmin(), id));
    }

    @GetMapping("/{id}/content")
    public ResponseEntity<byte[]> chunk(@PathVariable UUID id, @RequestParam long offset) throws IOException {
        return ResponseEntity.ok().cacheControl(CacheControl.noStore()).contentType(MediaType.APPLICATION_OCTET_STREAM)
                .body(exports.chunk(UserContext.requireAdmin(), id, offset));
    }

    @DeleteMapping("/{id}")
    public R<Void> discard(@PathVariable UUID id) throws IOException {
        exports.discard(UserContext.requireAdmin(), id);
        return R.ok();
    }
}
