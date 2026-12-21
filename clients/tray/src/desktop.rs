use std::collections::HashMap;

use anyhow::Result;
use ksni::{
    Icon, Status, ToolTip, Tray,
    menu::{MenuItem, StandardItem, SubMenu},
};
use tokio::sync::mpsc;
use uuid::Uuid;
use zbus::{Message, zvariant::Value};

use crate::policy::{Badge, Horizon, Notifications, Toast};

#[derive(Debug, PartialEq, Eq)]
pub enum Input {
    Open,
    Snooze(Uuid, Horizon),
    Dismiss(u32),
    Expire(u32),
    Activate(u32),
    Quit,
}

pub struct Item {
    pub badge: Badge,
    pub send: mpsc::UnboundedSender<Input>,
}

fn entry(label: impl Into<String>, action: impl Fn() -> Input + Send + Sync + 'static) -> MenuItem<Item> {
    StandardItem {
        label: label.into(),
        activate: Box::new(move |item: &mut Item| {
            let _ = item.send.send(action());
        }),
        ..Default::default()
    }
    .into()
}

impl Tray for Item {
    fn id(&self) -> String {
        env!("CARGO_PKG_NAME").into()
    }
    fn title(&self) -> String {
        format!("Sign-in recovery: {} pending · {} snoozed", self.badge.pending, self.badge.muted)
    }
    fn status(&self) -> Status {
        if self.badge.urgent { Status::NeedsAttention } else { Status::Active }
    }
    fn tool_tip(&self) -> ToolTip {
        ToolTip { title: self.title(), ..Default::default() }
    }
    fn icon_pixmap(&self) -> Vec<Icon> {
        vec![badge_icon(&self.badge)]
    }
    fn attention_icon_pixmap(&self) -> Vec<Icon> {
        self.icon_pixmap()
    }
    fn activate(&mut self, _: i32, _: i32) {
        let _ = self.send.send(Input::Open);
    }
    fn menu(&self) -> Vec<MenuItem<Self>> {
        let mut menu = vec![
            entry("Open Personal Console", || Input::Open),
            StandardItem { label: self.title(), enabled: false, ..Default::default() }.into(),
        ];
        for &(id, ref host) in &self.badge.snoozable {
            let submenu = Horizon::MENU.into_iter().map(|(h, label)| entry(label, move || Input::Snooze(id, h))).collect();
            menu.push(SubMenu { label: format!("Snooze {host}"), submenu, ..Default::default() }.into());
        }
        menu.push(entry("Quit", || Input::Quit));
        menu
    }
}

// StatusNotifierItem has no numeric badge property. Draw the count directly
// in its network-order ARGB pixmap, with the exact total also in the tooltip.
fn badge_icon(badge: &Badge) -> Icon {
    const GLYPHS: [u16; 11] = [0o75557, 0o26227, 0o71747, 0o71717, 0o55711, 0o74717, 0o74757, 0o71111, 0o75757, 0o75717, 0o02720];
    let mut icon = Icon { width: 32, height: 32, data: vec![0; 32 * 32 * 4] };
    let color = if badge.urgent { [255, 170, 56, 20] } else { [255, 53, 78, 99] };
    let label = if badge.pending > 99 { "99+".into() } else { badge.pending.to_string() };
    let scale = if label.len() == 3 { 2 } else { 3 };
    let left = (32 - (label.len() * 4 - 1) * scale) / 2;
    for (i, pixel) in icon.data.as_chunks_mut::<4>().0.iter_mut().enumerate() {
        let (x, y) = (i % 32, i / 32);
        if x.abs_diff(16).pow(2) + y.abs_diff(16).pow(2) < 16 * 16 {
            *pixel = color;
        }
        if x < left || y < (32 - 5 * scale) / 2 {
            continue;
        }
        let col = (x - left) / scale;
        let row = (y - (32 - 5 * scale) / 2) / scale;
        if row < 5
            && col % 4 < 3
            && let Some(&digit) = label.as_bytes().get(col / 4)
        {
            let shape = GLYPHS[if digit == b'+' { 10 } else { usize::from(digit - b'0') }];
            if shape & (1 << (14 - 3 * row - col % 4)) != 0 {
                pixel.fill(255);
            }
        }
    }
    icon
}

pub struct Desktop(pub zbus::Proxy<'static>);

impl Desktop {
    pub async fn connect() -> Result<Self> {
        let bus = zbus::Connection::session().await?;
        bus.request_name("org.fleetix.Hub.RecoveryTray").await?;
        Ok(Self(
            zbus::Proxy::new_owned(bus, "org.freedesktop.Notifications", "/org/freedesktop/Notifications", "org.freedesktop.Notifications")
                .await?,
        ))
    }
}

impl Notifications for Desktop {
    async fn notify(&self, replace: u32, toast: &Toast) -> Result<u32> {
        let hints = HashMap::from([("urgency", Value::U8(u8::from(replace == 0))), ("suppress-sound", Value::Bool(replace != 0))]);
        let body = toast.body.replace('&', "&amp;").replace('<', "&lt;").replace('>', "&gt;");
        let actions = ["default", "Open Personal Console", "ack", "Acknowledge"];
        let args = ("Fleetix Hub", replace, "dialog-password", &toast.title, body, &actions[..], hints, 0i32);
        Ok(self.0.call("Notify", &args).await?)
    }

    async fn close(&self, id: u32) -> Result<()> {
        self.0.call::<_, _, ()>("CloseNotification", &(id,)).await?;
        Ok(())
    }
}

pub fn signal(message: Message) -> Option<Input> {
    match message.header().member()?.as_str() {
        "ActionInvoked" => {
            let (id, action): (u32, String) = message.body().deserialize().ok()?;
            match action.as_str() {
                "default" => Some(Input::Activate(id)),
                "ack" => Some(Input::Dismiss(id)),
                _ => None,
            }
        }
        "NotificationClosed" => {
            let (id, reason): (u32, u32) = message.body().deserialize().ok()?;
            Some(if reason == 2 { Input::Dismiss(id) } else { Input::Expire(id) })
        }
        _ => None,
    }
}

// The console itself forwards --workspace to its existing activation socket.
// No task data, credential or login command belongs in this launch request.
pub fn console() -> tokio::process::Command {
    let mut command = tokio::process::Command::new("fleetix-hub-desktop");
    command.args(["--workspace", "today"]).env_remove("HUB_RECOVERY_TRAY_TOKEN_FILE");
    command
}
