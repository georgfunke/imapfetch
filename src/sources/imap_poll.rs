use super::{
    MailSource,
    common::{ImapConnection, MailPath, MessageTooLarge},
};
use crate::{
    config::ImapPollSourceConfig,
    hub::{HubSourceChannel, Mail, MailAgent, spawn_in_span},
};
use async_std::task;
use std::{collections::HashSet, sync::mpsc, thread, time::Duration};
use tracing::{Span, debug, error, info, info_span, trace, warn};

pub struct ImapPollSource {
    name: String,
    span: Span,
    config: ImapPollSourceConfig,
    worker: Option<thread::JoinHandle<()>>,
}
impl ImapPollSource {
    pub fn new(name: String, config: &ImapPollSourceConfig) -> Self {
        Self {
            span: info_span!("ImapPoll", %name),
            name,
            config: config.clone(),
            worker: None,
        }
    }
}
impl MailAgent for ImapPollSource {
    fn join(&mut self) {
        self.worker
            .take()
            .unwrap()
            .join()
            .expect("Thread exited with errors");
    }
}
impl MailSource for ImapPollSource {
    fn is_finished(&self) -> bool {
        self.worker.as_ref().is_some_and(|w| w.is_finished())
    }
    fn heartbeat_timeout(&self) -> Option<Duration> {
        Some(Duration::from_secs(self.config.interval * 2 + 600))
    }
    fn abandon(&mut self) {
        self.worker.take();
    }
    fn start(&mut self, channel: HubSourceChannel) {
        let _enter = self.span.enter();
        info!("Starting");
        trace!("Using Configuration:\n{:?}", self.config);

        let name = self.name.clone();
        let config = self.config.clone();

        self.worker = Some(spawn_in_span(&self.span, move || {
            let con = ImapConnection::new(
                config.server.clone(),
                config.port,
                config.auth.clone(),
                config.max_message_size,
            );
            // rejected mails stay unread, so remember which were already reported
            let mut reported: HashSet<(String, String, u32)> = HashSet::new();
            loop {
                channel.heartbeat();
                debug!("Polling for unread mails");
                match con.iter_mailboxes_recursive(None) {
                    Ok(mailboxes) => {
                        mailboxes.for_each(|mailbox| {
                            channel.heartbeat();
                            let mut unread_mails = Vec::new();
                            match task::block_on(con.iter_unseen(&mailbox)) {
                                Ok(unseen_messages) => unseen_messages.for_each(|unseen_message| {
                                    if let Err(e) = &unseen_message
                                        && let Some(dst) = &config.oversize_notice_to
                                        && let Some(large) = e.downcast_ref::<MessageTooLarge>()
                                        && reported.insert((
                                            mailbox.path(),
                                            large.message_id.clone(),
                                            large.size,
                                        ))
                                    {
                                        let notice = Mail::from_rfc822(
                                            name.clone(),
                                            large.notice_mail(&name, &mailbox.path()),
                                        );
                                        if let Err(e) = channel.notify_notice(dst, notice) {
                                            warn!("Failed to send oversize notice: {}", e);
                                        }
                                    }
                                    if let Ok((message_id, unseen_message)) = unseen_message {
                                        if config.logging {
                                            info!(
                                                "Received IMAP message: source={}, mailbox={}, sequence_id={}, size={}",
                                                name,
                                                mailbox.path(),
                                                message_id,
                                                unseen_message.len()
                                            );
                                        }
                                        match channel.notify_new_mail(Mail::from_rfc822(
                                            name.clone(),
                                            unseen_message,
                                        )) {
                                            Ok(()) => unread_mails.push(message_id),
                                            Err(e) => warn!(
                                                "Failed to persist received mail; leaving it on the IMAP server: {}",
                                                e
                                            ),
                                        }
                                    }
                                }),
                                Err(e) => {
                                    warn!(
                                        "Failed to scan mailbox {}:\n{}",
                                        mailbox.path(),
                                        e
                                    );
                                }
                            }
                            if !unread_mails.is_empty()
                                && let Err(e) = task::block_on(
                                    con.acknowledge_mails(&unread_mails, !config.keep),
                                )
                            {
                                warn!(
                                    "Failed to acknowledge messages in mailbox\n{}", e
                                );
                            }
                        });
                    }
                    Err(e) => {
                        error!(
                            "Failed to get recursive list of mailboxes to iterate\n{}",
                            e.backtrace()
                        );
                    }
                }

                // sleep until next poll is due - interrupt if requested to stop
                match channel.next_timeout(Duration::from_secs(config.interval)) {
                    Err(mpsc::RecvTimeoutError::Timeout) => {}
                    Err(mpsc::RecvTimeoutError::Disconnected) => break, // shutdown
                    _ => panic!(), // There currently are no SourceMessages
                }
            }
            info!("Stopping");
        }));
    }
}
