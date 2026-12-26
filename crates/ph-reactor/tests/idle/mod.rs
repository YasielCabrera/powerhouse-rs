use ph_reactor::Reactor;

/// Wait for the workers of the edits before. Each one looks at the queue once
/// more after its last job, so it can also run a job that a test accepts then.
pub async fn idle(r: &Reactor) {
    while r.worker_stats().scheduled_keys > 0 {
        tokio::time::sleep(std::time::Duration::from_millis(1)).await;
    }
}
