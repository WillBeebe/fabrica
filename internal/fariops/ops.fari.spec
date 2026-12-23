scenario ops_lifecycle_and_preemption
    entry inactive_status_code
    seed 42
    event at 0ms call "released"
    assert ops_all check_ops_suite() == true
    assert rm_busy remove_busy_denied() == true
end
