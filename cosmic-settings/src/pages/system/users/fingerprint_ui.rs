// Copyright 2023 System76 <info@system76.com>
// SPDX-License-Identifier: GPL-3.0-only

use cosmic::widget::{self, settings, text};
use cosmic::{Apply, Element, Task};
use cosmic_settings_page::{self as page, Section, section};
use futures::executor::block_on;
use libfprint_rs::FpContext;
use slotmap::{Key, SlotMap};

use crate::pages::system::users::fingerprint_client::{EnrollProgress, FingerprintClient};

#[derive(Clone, Debug)]
pub enum Message {
    SetUsername(String),
    StartEnrollNewFingerprint(String),
    CancelOngoingEnrollment,
    DeleteFingerprint(String),
    Surface(cosmic::surface::Action<crate::app::Message>),
}

impl From<Message> for crate::pages::Message {
    fn from(message: Message) -> Self {
        crate::pages::Message::FingerprintReader(message)
    }
}

pub struct Page {
    entity: page::Entity,
    fingerprint_client: FingerprintClient,
    username: String,
    current_enroll_progress: f32,
}

impl Default for Page {
    fn default() -> Self {
        let context = FpContext::new();
        let mut devices = context.devices();
        let fingerprint_client: FingerprintClient = FingerprintClient::new();

        // let fingerprint_reader = if !devices.is_empty() {
        //     Some(devices.remove(0))
        // } else {
        //     None
        // };

        Page {
            entity: page::Entity::null(),
            fingerprint_client,
            username: "".to_string(),
            current_enroll_progress: 0.0 as f32,
        }
    }
}

impl page::Page<crate::pages::Message> for Page {
    fn set_id(&mut self, entity: page::Entity) {
        self.entity = entity;
    }

    fn content(
        &self,
        sections: &mut SlotMap<section::Entity, Section<crate::pages::Message>>,
    ) -> Option<page::Content> {
        let devices_section = Section::default().view::<Page>(move |_binder, page, section| {
            // TODO: Don't block on UI thread, make has_fprint_scanner sychronous.
            if block_on(page.fingerprint_client.has_fprint_scanner()).is_ok() {
                return settings::section()
                    .title(&section.title)
                    .add(
                        settings::item::builder(fl!("fingerprints", "no-fprint-reader-detected"))
                            .control(cosmic::widget::space()),
                    )
                    .apply(Element::from)
                    .map(crate::pages::Message::FingerprintReader);
            }

            let mut sections_column = Vec::new();

            sections_column.push(
                widget::button::text(fl!("fingerprints", "left-thumb"))
                    .on_press(Message::StartEnrollNewFingerprint(
                        "test_fingerprint_id".to_string(),
                    ))
                    .class(widget::button::ButtonClass::Text)
                    .into(),
            );

            settings::view_column(sections_column)
                .apply(Element::from)
                .map(crate::pages::Message::FingerprintReader)
        });

        Some(vec![sections.insert(devices_section)])
    }

    fn info(&self) -> page::Info {
        page::Info::new("fingerprints", "fingerprint-symbolic").title(fl!("fingerprints"))
    }

    fn on_enter(&mut self) -> Task<crate::pages::Message> {
        Task::none()
    }

    // fn subscription(&self, _core: &cosmic::Core) -> Subscription<crate::pages::Message> {
    //     Subscription::batch(vec![])
    // }
}

impl page::AutoBind<crate::pages::Message> for Page {}

impl Page {
    pub fn set_username(&mut self, username: String) {
        self.username = username;
    }

    pub fn update(&mut self, message: Message) -> Task<crate::app::Message> {
        match message {
            Message::SetUsername(username) => {
                eprintln!("set username to {:?}", username);
                self.set_username(username);
                return cosmic::task::message(crate::app::Message::Page(self.entity));
            }
            Message::StartEnrollNewFingerprint(fingerprint_id) => {
                self.current_enroll_progress = 0.0;
                let _unused = self.fingerprint_client.start_enroll(
                    &self.username,
                    &fingerprint_id,
                    60_000,
                    |result| {
                        eprintln!("got result from enroll process: {:?}", result);
                    },
                    |progress: EnrollProgress| {
                        //  self.current_enroll_progress = progress.stage as f32 / progress.stages_total as f32;
                        eprintln!(
                            "fingerprint enroll progress: {:?}",
                            progress.stage as f32 / progress.stages_total as f32
                        );
                    },
                );
            }
            Message::CancelOngoingEnrollment => {
                let _unused = self.fingerprint_client.cancel_ongoing_enroll();
            }
            Message::DeleteFingerprint(fingerprint_id) => {
                let _unused = self
                    .fingerprint_client
                    .delete_fingerprint(&self.username, &fingerprint_id);
            }
            Message::Surface(a) => {
                return cosmic::task::message(crate::app::Message::Surface(a));
            }
        };

        Task::none()
    }
}
