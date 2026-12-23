//! Standalone model/1 driver. These models have independent TypeScript
//! implementations. No fixture or expected outcome is linked into this host.
use anyhow::Result;
use ph_model::{DomainError, Empty, Model, ModelBuilder, ModelType, Signal, cases, family, json};
use serde::{Deserialize, Serialize};

#[derive(Serialize, Deserialize, ModelType)]
struct Quota {
    minutes: i32,
}
#[derive(Serialize, Deserialize, ModelType)]
struct Labeled {
    minutes: i32,
    label: String,
}
#[derive(Serialize, Deserialize, ModelType, Default)]
struct Local {
    visible: bool,
}

#[derive(Serialize, Deserialize, ModelType)]
enum FormPriority {
    #[serde(rename = "LOW")]
    Low,
    #[serde(rename = "HIGH")]
    High,
}
#[derive(Serialize, Deserialize, ModelType, Default)]
struct FormState {
    tags: Vec<String>,
    days: Option<i32>,
    priorities: Option<Vec<FormPriority>>,
    note: Option<String>,
}
#[derive(Deserialize, ModelType)]
#[allow(dead_code)]
struct FormWindow {
    label: Option<String>,
    #[ph(default = 7)]
    days: i32,
}
#[derive(Deserialize, ModelType)]
struct Fill {
    #[ph(default = ["new", "open"])]
    tags: Vec<String>,
    #[ph(default = json!({"label":"short","days":3}))]
    #[allow(dead_code)]
    window: FormWindow,
    #[ph(default = [FormPriority::High])]
    priorities: Option<Vec<FormPriority>>,
    #[ph(default = "none")]
    #[allow(dead_code)]
    note: Option<String>,
}
/// The case shows what the action has. The typed input of Rust already has
/// the defaults of simple fields, so read those from the action.
fn form() -> ph_model::Result<Model> {
    let initial = FormState {
        days: Some(0),
        priorities: Some(vec![]),
        note: Some(String::new()),
        ..Default::default()
    };
    ModelBuilder::new("lab/form", "Form", 1, initial)
        .author("Powerhouse Rust Lab")
        .description("Input defaults")
        .global::<Fill>("operations", "fill", |state, fill, ctx| {
            let input = &ctx.action["input"];
            state.tags = fill.tags;
            state.days = input["window"]["days"].as_i64().map(|days| days as i32);
            state.priorities = fill.priorities;
            state.note = input["note"].as_str().map(str::to_owned);
            Ok(())
        })
        .build()
}

fn main() -> Result<()> {
    let mut registry = ph_examples::registry()?;
    let id = "example/quota";
    macro_rules! operations {
        ($model:expr) => {
            $model
                .author("Powerhouse")
                .description("Models the time quota available to a team.")
                .local_state(Local::default())
                .global::<Quota>("tracking", "logMinutes", |state, log, ctx| {
                    if log.minutes > state.minutes {
                        return Err(DomainError::new("QUOTA_EXCEEDED", "QuotaExceeded"));
                    }
                    state.minutes -= log.minutes;
                    ctx.signal(Signal::CopyChildDocument {
                        id: ctx.action["id"].as_str().unwrap_or_default().into(),
                        new_id: "entry-unsigned".into(),
                    });
                    Ok(())
                })
                .error("logMinutes", "QuotaExceeded", "QUOTA_EXCEEDED")
                .local::<Empty>("tracking", "toggleQuota", |state, _, _| {
                    state.visible = !state.visible;
                    Ok(())
                })
        };
    }
    let first = operations!(ModelBuilder::new(id, "Quota", 1, Quota { minutes: 10 })).build()?;
    let second = operations!(ModelBuilder::new(
        id,
        "Quota",
        2,
        Labeled {
            minutes: 10,
            label: "Initial".into()
        }
    ))
    .upgrade_from::<Quota, Local>(1, |previous, local, _, _| {
        Ok((
            Labeled {
                minutes: previous.minutes,
                label: "example/quota".into(),
            },
            local,
        ))
    })
    .build()?;
    registry.register_all(family([first, second])?)?;
    registry.register_all([form()?])?;
    cases::drive(&registry)?;
    Ok(())
}
