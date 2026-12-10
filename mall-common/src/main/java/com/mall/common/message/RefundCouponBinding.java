package com.mall.common.message;

public sealed interface RefundCouponBinding {

    Kind kind();

    static Bound bound(long couponId) {
        return new Bound(couponId);
    }

    static Unbound unbound() {
        return Unbound.INSTANCE;
    }

    static Unspecified unspecified() {
        return Unspecified.INSTANCE;
    }

    record Bound(long couponId) implements RefundCouponBinding {
        public Bound {
            if (couponId <= 0) {
                throw new IllegalArgumentException("couponId must be positive");
            }
        }

        @Override
        public Kind kind() {
            return Kind.BOUND;
        }
    }

    enum Unbound implements RefundCouponBinding {
        INSTANCE;

        @Override
        public Kind kind() {
            return Kind.UNBOUND;
        }
    }

    enum Unspecified implements RefundCouponBinding {
        INSTANCE;

        @Override
        public Kind kind() {
            return Kind.UNSPECIFIED;
        }
    }

    enum Kind {
        BOUND, UNBOUND, UNSPECIFIED
    }
}
