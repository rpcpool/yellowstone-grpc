use tokio::{sync::Mutex, task::block_in_place};

/// Runs one caller's long work at a time, and off the runtime's workers, so that many clients that
/// join at once do not hold up the others. It needs a multi-thread runtime.
pub async fn run_in_turn<T>(long_work: impl FnOnce() -> T) -> T {
    static TURN: Mutex<()> = Mutex::const_new(());
    let _turn = TURN.lock().await;
    block_in_place(long_work)
}
