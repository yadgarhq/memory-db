use super::*;

#[test]
fn decay_accepts_the_closed_unit_interval_only() {
    for ok in [0.0, -0.0, 0.5, 1.0] {
        assert!(check_decay(ok).is_ok(), "{ok}");
    }
    for bad in [
        -f64::MIN_POSITIVE,
        1.0 + f64::EPSILON,
        f64::NAN,
        f64::INFINITY,
    ] {
        let status = check_decay(bad).expect_err("refused");
        assert_eq!(status.code(), tonic::Code::InvalidArgument);
        assert!(status.message().starts_with("decay"));
    }
}

#[test]
fn delta_must_be_finite_and_may_be_negative() {
    for ok in [0.0, -1.0, f64::MAX, f64::MIN] {
        assert!(check_delta(ok).is_ok(), "{ok}");
    }
    for bad in [f64::NAN, f64::INFINITY, f64::NEG_INFINITY] {
        let status = check_delta(bad).expect_err("refused");
        assert!(status.message().starts_with("delta"));
    }
}

#[test]
fn the_floor_is_the_first_heat_whose_product_is_not_zero() {
    for decay in [1.0, 0.5, 0.25, 0.3, 1e-10, 1e-300, f64::from_bits(1), 0.999] {
        let floor = underflow_floor(decay);
        assert_ne!(floor * decay, 0.0, "decay {decay}");
        let below = f64::from_bits(floor.to_bits() - 1);
        assert_eq!(below * decay, 0.0, "decay {decay}");
    }
    assert_eq!(underflow_floor(1.0), f64::from_bits(1));
    // 2^-1074 * 0.5 is exactly half an ulp and rounds to even, 0.
    assert_eq!(underflow_floor(0.5), f64::from_bits(2));
    assert_eq!(underflow_floor(0.0), 0.0);
}

#[test]
fn the_payload_tells_every_field_apart() {
    let base = payload("a", 0.5, 1.0);
    assert_eq!(base, payload("a", 0.5, 1.0));
    assert_ne!(base, payload("b", 0.5, 1.0));
    assert_ne!(base, payload("a", 0.25, 1.0));
    assert_ne!(base, payload("a", 0.5, 2.0));
    assert_ne!(payload("a", 0.0, 1.0), payload("a", -0.0, 1.0));
}
