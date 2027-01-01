use crate::{
    config::TestDestinationConfig,
    hub::{DestinationMessage, HubDestinationChannel, MailAgent, spawn_in_span},
};
use std::thread;
use tracing::{Span, info, info_span, trace};

use super::MailDestination;

pub struct TestDestination {
    span: Span,
    config: TestDestinationConfig,
    worker: Option<thread::JoinHandle<()>>,
}
impl TestDestination {
    pub fn new(name: String, config: &TestDestinationConfig) -> Self {
        Self {
            span: info_span!("TestDst", %name),
            config: config.clone(),
            worker: None,
        }
    }
}
impl MailAgent for TestDestination {
    fn join(&mut self) {
        self.worker
            .take()
            .unwrap()
            .join()
            .expect("Thread exited with errors");
    }
}
impl MailDestination for TestDestination {
    fn start(&mut self, channel: HubDestinationChannel) {
        let _enter = self.span.enter();
        info!("Starting");
        trace!("Using Configuration:\n{:?}", self.config);
        let config = self.config.clone();
        self.worker = Some(spawn_in_span(&self.span, move || {
            let mut fails_remaining = config.fail_n_first;
            while let Ok(DestinationMessage::Mail { mail }) = channel.next() {
                if fails_remaining > 0 {
                    info!("Got Mail: Simulating send failure.");
                    fails_remaining -= 1;
                    channel.notify_failed_send(mail);
                } else {
                    info!("Got Mail: Simulating success");
                    channel.notify_successful_send(mail);
                }
            }
            info!("Stopping");
        }));
    }
}
