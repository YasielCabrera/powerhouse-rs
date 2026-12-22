//! Standalone model/1 driver. These models have independent TypeScript
//! implementations. No fixture or expected outcome is linked into this host.
use anyhow::Result;
use ph_model::{DomainError, Empty, ModelBuilder, ModelType, Signal, cases, family};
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
    cases::drive(&registry)?;
    Ok(())
}
