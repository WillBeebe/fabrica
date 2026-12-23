scenario scheduler_placement_and_validation
    entry check_budget_exceeded_ok
    seed 42
    event at 0ms call 15
    assert budget_ok check_budget_exceeded_ok(15) == true
    assert budget_cap check_budget_exceeded_ok(35) == false
    assert sched_wild check_sched_wildcards_and_budget() == true
    assert inv_snap check_inventory_and_snapshot_ok() == true
end
