use std::sync::Arc;
use tokio::sync::{watch, Mutex, MutexGuard, OwnedRwLockReadGuard, RwLock, RwLockWriteGuard};

/// Stop new work and wait for tasks already admitted to finish their current
/// operation and release their leases.
#[derive(Clone)]
pub(crate) struct Admission(Arc<State>);

struct State {
    paused: watch::Sender<bool>,
    active: Arc<RwLock<()>>,
    transaction: Mutex<()>,
}

impl Default for Admission {
    fn default() -> Self {
        Self(Arc::new(State {
            paused: watch::channel(false).0,
            active: Arc::new(RwLock::new(())),
            transaction: Mutex::new(()),
        }))
    }
}

impl Admission {
    pub(crate) fn subscribe(&self) -> watch::Receiver<bool> {
        self.0.paused.subscribe()
    }

    pub(crate) async fn until_open(&self) {
        let _ = self.subscribe().wait_for(|paused| !*paused).await;
    }

    pub(crate) async fn enter(&self) -> Option<OwnedRwLockReadGuard<()>> {
        let mut pause = self.subscribe();
        let permit = tokio::select! {
            biased;
            _ = wait_paused(&mut pause) => return None,
            permit = self.0.active.clone().read_owned() => permit,
        };
        let open = !*pause.borrow();
        open.then_some(permit)
    }

    pub(crate) async fn enter_when_open(&self) -> OwnedRwLockReadGuard<()> {
        loop {
            self.until_open().await;
            if let Some(permit) = self.enter().await {
                return permit;
            }
        }
    }

    pub(crate) fn permits(&self, permit: &OwnedRwLockReadGuard<()>) -> bool {
        Arc::ptr_eq(&self.0.active, OwnedRwLockReadGuard::rwlock(permit)) && !*self.0.paused.borrow()
    }

    pub(crate) async fn pause(&self) -> Paused<'_> {
        let transaction = self.0.transaction.lock().await;
        // Own the resume before awaiting the drain. A timeout or caller
        // cancellation must reopen admission even with a client still busy.
        let mut paused = Paused { admission: self, _transaction: transaction, _drained: None };
        self.0.paused.send_replace(true);
        paused._drained = Some(self.0.active.write().await);
        paused
    }
}

pub(crate) async fn wait_paused(pause: &mut watch::Receiver<bool>) {
    if pause.wait_for(|paused| *paused).await.is_err() {
        std::future::pending::<()>().await;
    }
}

pub(crate) struct Paused<'a> {
    admission: &'a Admission,
    _transaction: MutexGuard<'a, ()>,
    _drained: Option<RwLockWriteGuard<'a, ()>>,
}

impl Drop for Paused<'_> {
    fn drop(&mut self) {
        self.admission.0.paused.send_replace(false);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn pause_drains_clients_and_cancelled_drain_reopens_admission() {
        let admission = Admission::default();
        let active = admission.enter().await.unwrap();
        assert!(admission.permits(&active));
        assert!(!Admission::default().permits(&active));
        let mut waiting = Box::pin(admission.pause());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        assert!(!admission.permits(&active));
        assert!(admission.enter().await.is_none());
        drop(waiting);
        assert!(admission.enter().await.is_some());

        let mut waiting = Box::pin(admission.pause());
        assert!(futures_util::poll!(&mut waiting).is_pending());
        drop(active);
        let paused = waiting.await;
        assert!(admission.enter().await.is_none());
        drop(paused);
        assert!(admission.enter().await.is_some());
    }
}
