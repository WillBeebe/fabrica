generator small_nonneg
    kind int_range
    output Int64
    min_int 0
    max_int 50000
end

property add_sub_roundtrip
    forall x: Int64 from small_nonneg
    invariant prop_add_sub_roundtrip(x)
    max_cases 16
    shrink_max_steps 4
end

scenario arithmetic_cost_and_refund_checks
    entry check_ceil_128
    seed 42
    event at 0ms call check_ceil_128()
    assert add_ov check_arith_add_overflow(9223372036854775807, 1) == true
    assert add_min_ov check_arith_add_overflow(-9223372036854775807 - 1, -1) == true
    assert sub_min_ov check_arith_sub_overflow(-9223372036854775807 - 1, 1) == true
    assert mul_ov check_arith_mul_overflow(3000000000, 4000000000) == true
    assert ceil_128 check_ceil_128() == true
    assert cost_refund check_cost_and_refund_ok() == true
    assert pack_rep check_packing_and_report_ok() == true
end
