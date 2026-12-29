mod reflex_ctrl
import nc_reflex

// Adaptive concurrency window step using TCP-style AIMD.
pub fn reflex_aimd_step(current_window: i64, min_w: i64, max_w: i64, congested: bool) -> i64 {
    let s0: AimdState = aimd_new(current_window, min_w, max_w, 1)
    if congested {
        return aimd_on_congestion(s0).window
    }
    return aimd_on_success(s0).window
}

// Deterministic full-jitter exponential backoff for queue retries.
pub fn reflex_retry_delay_ms(attempt: i64, base_ms: i64, cap_ms: i64, jitter_01: f64) -> i64 {
    return backoff_full_jitter_ms(attempt, base_ms, cap_ms, jitter_01)
}

pub fn reflex_backoff_json(attempt: i64, base_ms: i64, cap_ms: i64, win: i64, congested: bool) -> str {
    let next_w: i64 = reflex_aimd_step(win, 1, 128, congested)
    let delay: i64 = reflex_retry_delay_ms(attempt, base_ms, cap_ms, 0.5)
    let s1: str = str_concat("{\"ok\":true,\"next_window\":", i64_to_str(next_w))
    return str_concat(s1, str_concat(",\"retry_delay_ms\":", str_concat(i64_to_str(delay), "}")))
}

@test
fn test_conduit_reflex_aimd_and_backoff() {
    assert(reflex_aimd_step(10, 2, 20, false) == 11)
    assert(reflex_aimd_step(10, 2, 20, true) == 5)
    assert(reflex_aimd_step(2, 2, 20, true) == 2)
    assert(reflex_retry_delay_ms(2, 100, 1000, 0.5) == 200)
    assert(reflex_retry_delay_ms(10, 100, 1000, 1.0) == 1000)
    assert(str_contains(reflex_backoff_json(2, 100, 1000, 10, true), "\"next_window\":5"))
}
