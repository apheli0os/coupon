package com.mall.seckill.drill;

import com.mysql.cj.jdbc.result.ResultSetInternalMethods;
import com.mysql.cj.protocol.a.result.ResultsetRowsStreaming;
import jakarta.servlet.Filter;
import jakarta.servlet.http.HttpServletResponse;
import jakarta.servlet.http.HttpServletResponseWrapper;
import org.apache.ibatis.executor.statement.StatementHandler;
import org.apache.ibatis.plugin.Interceptor;
import org.apache.ibatis.plugin.Intercepts;
import org.apache.ibatis.plugin.Invocation;
import org.apache.ibatis.plugin.Signature;
import org.springframework.boot.test.context.TestConfiguration;
import org.springframework.boot.web.servlet.FilterRegistrationBean;
import org.springframework.context.annotation.Bean;

import java.sql.Connection;
import java.sql.SQLException;
import java.sql.Statement;
import java.util.List;

@TestConfiguration(proxyBeanMethods = false)
public class ActivityCursorProbe {
    @Bean
    LeaseObserver activityCursorObserver() {
        return new LeaseObserver();
    }

    @Bean
    FilterRegistrationBean<Filter> activityCursorFilter(LeaseObserver observer) {
        var registration = new FilterRegistrationBean<Filter>();
        registration.setUrlPatterns(List.of("/api/seckill/activities"));
        registration.setFilter((request, response, chain) -> {
            try {
                chain.doFilter(request, new HttpServletResponseWrapper((HttpServletResponse) response) {
                    @Override
                    public void setContentLengthLong(long length) {
                        setHeader("X-Test-MySQL-Cursor", observer.atDownload());
                        super.setContentLengthLong(length);
                    }
                });
            } finally {
                observer.lease.remove();
            }
        });
        return registration;
    }

    @Intercepts(@Signature(type = StatementHandler.class, method = "queryCursor", args = Statement.class))
    static final class LeaseObserver implements Interceptor {
        private final ThreadLocal<Lease> lease = new ThreadLocal<>();

        @Override
        public Object intercept(Invocation invocation) throws Throwable {
            var statement = (Statement) invocation.getArgs()[0];
            var result = invocation.proceed();
            var rows = statement.getResultSet().unwrap(ResultSetInternalMethods.class).getRows();
            lease.set(new Lease(statement.getConnection(), rows instanceof ResultsetRowsStreaming<?>));
            return result;
        }

        private String atDownload() {
            Lease observed = lease.get();
            try {
                return observed != null && observed.streaming() && observed.connection().isClosed()
                        ? "streamed-and-released" : "missing-stream-or-held-connection";
            } catch (SQLException e) {
                throw new IllegalStateException(e);
            }
        }
    }

    private record Lease(Connection connection, boolean streaming) { }
}
