scenario grants_and_model_gate_checks
    entry valid_grant_id
    seed 42
    event at 0ms call "gpt-5"
    assert roundtrip check_grants_roundtrip() == true
    assert model_gate check_model_gate_ops() == true
    assert grant_id_good valid_grant_id("model_a.v1") == true
    assert grant_id_wild valid_grant_id("model*") == false
    assert ws_path_clean valid_workspace_path("/var/lib/fabrica") == true
    assert ws_path_root valid_workspace_path("/") == false
end
