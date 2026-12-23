scenario state_restore_and_trace_checks
    entry check_state_schema
    seed 42
    event at 0ms call "fabrica/state/v1"
    assert schema_ok check_state_schema("fabrica/state/v1") == true
    assert schema_bad check_state_schema("bad") == false
    assert state_trace check_restore_and_trace_ok() == true
end
