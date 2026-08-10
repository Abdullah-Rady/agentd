#[test]
fn second_lock_is_denied() {
    let dir = std::env::temp_dir().join(format!("agentd-lock-test-{}", std::process::id()));
    std::fs::create_dir_all(&dir).unwrap();
    let _first = agentd_daemon::paths::LockGuard::acquire(&dir.join("agentd.lock")).unwrap();
    let second = agentd_daemon::paths::LockGuard::acquire(&dir.join("agentd.lock"));
    assert!(second.is_err());
    std::fs::remove_dir_all(&dir).ok();
}
