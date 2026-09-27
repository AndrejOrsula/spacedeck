//! Per-card GPU memory availability on native Fleet views.

#[path = "support/gpu_memory.rs"]
mod gpu_memory;

#[test]
fn gpu_memory_states_remain_visible_wide_and_narrow() {
    gpu_memory::verify(gpu_memory::native_rows);
}

#[test]
fn host_detail_scroll_reaches_all_cards_wide_and_narrow() {
    gpu_memory::verify_host_detail(gpu_memory::native_rows);
}
