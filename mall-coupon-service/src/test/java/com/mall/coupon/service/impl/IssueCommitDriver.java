package com.mall.coupon.service.impl;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.sql.Connection;
import java.sql.Driver;
import java.sql.DriverManager;
import java.sql.DriverPropertyInfo;
import java.sql.SQLException;
import java.util.Properties;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.logging.Logger;

public class IssueCommitDriver implements Driver {
    private static final ConcurrentHashMap<String, Plan> PLANS = new ConcurrentHashMap<>();

    private record Plan(AtomicInteger remaining, boolean committed) { }

    public static java.sql.Timestamp h2Sysdate() {
        return new java.sql.Timestamp(System.currentTimeMillis());
    }

    static void disconnect(String url, int occurrence, boolean committed) {
        PLANS.put(url, new Plan(new AtomicInteger(occurrence), committed));
    }

    static boolean armed(String url) {
        return PLANS.containsKey(url);
    }

    static void clear(String url) {
        PLANS.remove(url);
    }

    @Override
    public Connection connect(String url, Properties info) throws SQLException {
        if (!acceptsURL(url)) {
            return null;
        }
        Connection delegate = DriverManager.getConnection(url, info);
        boolean h2 = url.startsWith("jdbc:h2:");
        return (Connection) Proxy.newProxyInstance(getClass().getClassLoader(), new Class<?>[]{Connection.class},
                (proxy, method, args) -> {
                    if (h2 && "prepareStatement".equals(method.getName()) && args != null && args.length > 0
                            && args[0] instanceof String sql && sql.contains("SYSDATE(3)")) {
                        args[0] = sql.replace("SYSDATE(3)", "MALL_SYSDATE()");
                    }
                    if ("commit".equals(method.getName())) {
                        var plan = PLANS.get(url);
                        if (plan != null && plan.remaining().decrementAndGet() == 0 && PLANS.remove(url, plan)) {
                            if (plan.committed()) {
                                delegate.commit();
                            }
                            delegate.close();
                            throw new SQLException("Synthetic coupon connection lost on commit", "08006");
                        }
                    }
                    try {
                        return method.invoke(delegate, args);
                    } catch (InvocationTargetException error) {
                        throw error.getCause();
                    }
                });
    }

    @Override
    public boolean acceptsURL(String url) {
        return url.startsWith("jdbc:h2:mem:coupon_issue_") || url.matches("jdbc:mysql://127[.]0[.]0[.]1:[0-9]+/coupon_probe_ds[01][?].+");
    }

    @Override
    public DriverPropertyInfo[] getPropertyInfo(String url, Properties info) {
        return new DriverPropertyInfo[0];
    }

    @Override
    public int getMajorVersion() {
        return 1;
    }

    @Override
    public int getMinorVersion() {
        return 0;
    }

    @Override
    public boolean jdbcCompliant() {
        return false;
    }

    @Override
    public Logger getParentLogger() {
        return Logger.getLogger("com.mall.coupon.issuance.test");
    }
}
