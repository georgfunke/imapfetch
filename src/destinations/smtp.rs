use crate::{
    config::{AuthMethod, SmtpDestinationConfig},
    hub::{DestinationMessage, HubDestinationChannel, MailAgent, spawn_in_span},
};
use lettre::{
    Address, SmtpTransport, Transport, address::Envelope, transport::smtp::authentication as auth,
};
use std::thread;
use tracing::{Span, error, info, info_span, trace, warn};

use super::MailDestination;

pub struct SmtpDestination {
    span: Span,
    config: SmtpDestinationConfig,
    worker: Option<thread::JoinHandle<()>>,
}
impl SmtpDestination {
    pub fn new(name: String, config: &SmtpDestinationConfig) -> Self {
        Self {
            span: info_span!("Smtp", %name),
            config: config.clone(),
            worker: None,
        }
    }
}
impl MailAgent for SmtpDestination {
    fn join(&mut self) {
        self.worker
            .take()
            .unwrap()
            .join()
            .expect("Thread exited with errors");
    }
}
impl MailDestination for SmtpDestination {
    fn start(&mut self, channel: HubDestinationChannel) {
        let _enter = self.span.enter();
        info!("Starting");
        let recipient: Address = match self.config.recipient.parse() {
            Ok(recipient) => recipient,
            Err(err) => {
                error!("Configured recipient is not a valid mail address: {}", err);
                return;
            }
        };
        trace!("Using Configuration:\n{:?}", self.config);
        let config = self.config.clone();

        if matches!(config.encryption, crate::config::Encryption::None)
            && matches!(
                config.auth,
                Some(AuthMethod::Plain { .. } | AuthMethod::Login { .. })
            )
        {
            error!("Refusing to send SMTP credentials without encryption; use ssl or starttls");
            return;
        }
        self.worker = Some(spawn_in_span(&self.span, move || {
            let mut connection_builder = match config.encryption {
                crate::config::Encryption::None => SmtpTransport::builder_dangerous(&config.server),
                crate::config::Encryption::Ssl => {
                    SmtpTransport::relay(&config.server).expect("Failed to initialize smtp client")
                }
                crate::config::Encryption::Starttls => {
                    SmtpTransport::starttls_relay(&config.server)
                        .expect("Failed to initialize smtp client")
                }
            };

            connection_builder = connection_builder.port(config.port);

            // configure authentication
            if let Some(auth) = config.auth {
                match auth {
                    AuthMethod::None => {}
                    AuthMethod::Plain { user, password, .. } => {
                        connection_builder = connection_builder
                            .credentials(auth::Credentials::new(user, password))
                            .authentication(vec![auth::Mechanism::Plain]);
                    }
                    AuthMethod::Login { user, password, .. } => {
                        connection_builder = connection_builder
                            .credentials(auth::Credentials::new(user, password))
                            .authentication(vec![auth::Mechanism::Login]);
                    }
                }
            }

            let mailer = connection_builder.build();

            while let Ok(DestinationMessage::Mail { mail }) = channel.next() {
                // Send raw mail using constructed envelope
                let evenlope = Envelope::new(None, vec![recipient.clone()]).unwrap();
                match mailer.send_raw(&evenlope, &mail.data) {
                    Ok(_) => {
                        info!("Successfully sent mail");
                        channel.notify_successful_send(mail);
                    }
                    Err(err) => {
                        if err.is_permanent() {
                            warn!(
                                "The destination server does not accept this email, will not try again:\n{}",
                                err
                            );
                            channel.notify_permanent_failure(mail);
                        } else {
                            error!("Error while sending mail:\n{}", err);
                            channel.notify_failed_send(mail);
                        }
                    }
                }
            }
            info!("Stopping");
        }));
    }
}
