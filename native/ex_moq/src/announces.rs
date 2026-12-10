use hang::moq_net::announce::{Kind, Update};
use rustler::{LocalPid, OwnedEnv};
use tokio::task::AbortHandle;

use crate::{messages, runtime, session};

/// Reports the route announcements a session's subscribe origin sees.
///
/// The task replays the broadcasts already announced, then reports each
/// announce and retraction until the origin closes or the handle is closed.
pub(crate) struct Handle {
    task: AbortHandle,
}

impl Handle {
    pub(crate) fn close(&self) {
        self.task.abort();
    }
}

impl Drop for Handle {
    fn drop(&mut self) {
        self.task.abort();
    }
}

pub(crate) fn spawn(session: &session::Handle, pid: LocalPid) -> Handle {
    let origin = session.subscribe.consume();

    let task = runtime().spawn(async move {
        let mut announced = origin.announced();
        let mut env = OwnedEnv::new();

        while let Some(update) = announced.next().await {
            if report(&mut env, pid, update).is_err() {
                return;
            }
        }

        let _ = messages::send_announces_closed(&mut env, pid);
    });

    Handle {
        task: task.abort_handle(),
    }
}

/// A re-priced route (`Kind::Updated`) keeps the path served, so it is not reported.
fn report(env: &mut OwnedEnv, pid: LocalPid, update: Update) -> Result<(), messages::PidDead> {
    let path = update.prefix.to_string();

    match update.kind {
        Kind::Announced => messages::send_announced(env, pid, &path),
        Kind::Retracted => messages::send_unannounced(env, pid, &path),
        Kind::Updated => Ok(()),
    }
}
