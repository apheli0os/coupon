package com.mall.order.config;

import com.mall.order.service.OrderDbCategory;
import com.mall.order.service.OrderDbConnectionMetrics;
import com.mall.order.service.OrderDbConnectionMetrics.AcquireOutcome;
import com.mall.order.service.OrderDbConnectionMetrics.OperationOutcome;
import com.mall.order.service.OrderDbContext;
import com.mall.order.service.OrderDbContext.PaymentPhase;
import org.springframework.jdbc.datasource.DelegatingDataSource;

import javax.sql.DataSource;
import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.SQLException;
import java.sql.SQLTimeoutException;
import java.sql.SQLTransientConnectionException;
import java.util.concurrent.atomic.AtomicBoolean;

public final class ObservedOrderDataSource extends DelegatingDataSource implements AutoCloseable {

    private final OrderDbContext context;
    private final OrderDbConnectionMetrics metrics;

    public ObservedOrderDataSource(
            DataSource targetDataSource,
            OrderDbContext context,
            OrderDbConnectionMetrics metrics) {
        super(targetDataSource);
        this.context = context;
        this.metrics = metrics;
    }

    @Override
    public Connection getConnection() throws SQLException {
        return observeAcquire(() -> super.getConnection());
    }

    @Override
    public Connection getConnection(String username, String password) throws SQLException {
        return observeAcquire(() -> super.getConnection(username, password));
    }

    @Override
    public void close() throws Exception {
        DataSource target = getTargetDataSource();
        if (target instanceof AutoCloseable closeable) {
            closeable.close();
        }
    }

    @FunctionalInterface
    private interface ConnectionSupplier {
        Connection open() throws SQLException;
    }

    private Connection observeAcquire(ConnectionSupplier supplier) throws SQLException {
        OrderDbCategory category = context.current();
        PaymentPhase phase = category == OrderDbCategory.PAY ? context.paymentPhase() : PaymentPhase.OTHER;
        long start = System.nanoTime();
        Connection physical;
        try {
            physical = supplier.open();
        } catch (SQLException failure) {
            metrics.recordAcquireNanos(category, classifyAcquireFailure(failure), System.nanoTime() - start);
            throw failure;
        } catch (RuntimeException failure) {
            metrics.recordAcquireNanos(category, AcquireOutcome.ERROR, System.nanoTime() - start);
            throw failure;
        }
        long acquired = System.nanoTime();
        metrics.recordAcquireNanos(category, AcquireOutcome.OK, acquired - start);
        if (physical == null) {
            return null;
        }
        return (Connection) Proxy.newProxyInstance(
                Connection.class.getClassLoader(),
                new Class<?>[]{Connection.class},
                new ObservedConnectionHandler(physical, category, phase, acquired, metrics));
    }

    private static AcquireOutcome classifyAcquireFailure(SQLException failure) {
        if (failure instanceof SQLTimeoutException || failure instanceof SQLTransientConnectionException) {
            return AcquireOutcome.TIMEOUT;
        }
        return AcquireOutcome.ERROR;
    }

    private static final class ObservedConnectionHandler implements InvocationHandler {

        private final Connection delegate;
        private final OrderDbCategory category;
        private final PaymentPhase phase;
        private final long acquiredNanos;
        private final OrderDbConnectionMetrics metrics;
        private final AtomicBoolean closed = new AtomicBoolean(false);

        private ObservedConnectionHandler(
                Connection delegate,
                OrderDbCategory category,
                PaymentPhase phase,
                long acquiredNanos,
                OrderDbConnectionMetrics metrics) {
            this.delegate = delegate;
            this.category = category;
            this.phase = phase;
            this.acquiredNanos = acquiredNanos;
            this.metrics = metrics;
        }

        @Override
        public Object invoke(Object proxy, Method method, Object[] args) throws Throwable {
            String name = method.getName();
            if ("equals".equals(name) && method.getParameterCount() == 1) {
                return proxy == args[0];
            }
            if ("hashCode".equals(name) && method.getParameterCount() == 0) {
                return System.identityHashCode(proxy);
            }
            if ("toString".equals(name) && method.getParameterCount() == 0) {
                return delegate.toString();
            }
            if ("unwrap".equals(name) && method.getParameterCount() == 1 && args[0] instanceof Class<?> iface) {
                if (iface.isInstance(proxy)) {
                    return proxy;
                }
                return invokeDelegate(method, args);
            }
            if ("isWrapperFor".equals(name) && method.getParameterCount() == 1 && args[0] instanceof Class<?> iface) {
                if (iface.isInstance(proxy)) {
                    return true;
                }
                return invokeDelegate(method, args);
            }
            if ("commit".equals(name) && method.getParameterCount() == 0) {
                long start = System.nanoTime();
                OperationOutcome outcome = OperationOutcome.ERROR;
                try {
                    delegate.commit();
                    outcome = OperationOutcome.OK;
                    return null;
                } finally {
                    metrics.recordCommitNanos(category, phase, outcome, System.nanoTime() - start);
                }
            }
            if ("close".equals(name) && method.getParameterCount() == 0) {
                OperationOutcome outcome = OperationOutcome.OK;
                try {
                    return invokeDelegate(method, args);
                } catch (Throwable failure) {
                    outcome = OperationOutcome.ERROR;
                    throw failure;
                } finally {
                    if (!closed.getAndSet(true)) {
                        metrics.recordHoldNanos(category, outcome, System.nanoTime() - acquiredNanos);
                    }
                }
            }
            return invokeDelegate(method, args);
        }

        private Object invokeDelegate(Method method, Object[] args) throws Throwable {
            try {
                return method.invoke(delegate, args);
            } catch (InvocationTargetException failure) {
                throw failure.getTargetException();
            }
        }
    }
}
