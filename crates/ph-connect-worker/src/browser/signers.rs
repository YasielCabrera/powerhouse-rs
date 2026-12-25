//! The accounts of other signers. A grant names an address, so the worker must
//! know which address stands behind the key of an operation. The service of the
//! site has the credentials that prove it.
use anyhow::Result;
use futures::channel::oneshot;
use ph_identity::{
    Claims, IdentityError, IssuedCredentials, RenownSource, issued_credential,
    switchboard_credentials_query,
};
use ph_reactor::{Reactor, SignerTrust};
use ph_sdk::{Action, CancellationToken, DocumentKey, Event};
use ph_store::{Commit, Store};
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, PoisonError},
};
use tokio::sync::{Notify, broadcast::error::RecvError};
use wasm_bindgen::prelude::*;
use wasm_bindgen_futures::{JsFuture, spawn_local};

#[wasm_bindgen]
extern "C" {
    #[wasm_bindgen(catch,js_name=phCredentials)]
    fn ask_service(handle: u32, request: &str) -> std::result::Result<js_sys::Promise, JsValue>;
}

/// The proofs that this profile already has. Each one is verified again.
const PROOFS: &str = "browser.credentials";
/// As in TypeScript, a refusal counts for a minute, and only in memory.
const REFUSED_MS: f64 = 60_000.;
const MAX_REMEMBERED: usize = 10_000;
/// A service that did not answer about a signer gets the question again after
/// this time. After some failures in a row, it gets no other question either.
const SILENT_MS: f64 = 15_000.;
const FAILURES: u32 = 3;

pub(super) struct Signers {
    /// This worker. Its own key needs no proof from the service.
    pub own: Claims,
    pub issued: IssuedCredentials,
    /// Refuse an operation whose signer has no proof.
    pub strict: bool,
    /// The function of the page project that asks the service.
    pub service: Option<u32>,
    pub store: Arc<dyn Store>,
    pub stop: CancellationToken,
    pub asked: Mutex<Asked>,
    /// Something changed that can give a waiting operation its account.
    pub found: Notify,
}

/// What the service said, or did not say, a short time ago.
#[derive(Default)]
pub(super) struct Asked {
    /// Signers without a proof, and when to ask again.
    refused: BTreeMap<String, f64>,
    /// Signers without an answer, and when to ask again.
    silent: BTreeMap<String, f64>,
    /// The questions in a row that had no answer.
    failures: u32,
    away_until: f64,
}
impl Asked {
    fn remember(list: &mut BTreeMap<String, f64>, slot: String, until: f64) {
        if list.len() >= MAX_REMEMBERED {
            list.clear();
        }
        list.insert(slot, until);
    }
    fn failed(&mut self, slot: String) {
        let until = js_sys::Date::now() + SILENT_MS;
        self.failures += 1;
        if self.failures >= FAILURES {
            self.away_until = until;
        }
        Self::remember(&mut self.silent, slot, until);
    }
}

/// The binding that a proof is for.
fn slot(claims: &Claims) -> String {
    let address = claims.address.to_ascii_lowercase();
    let Claims {
        network_id,
        chain_id,
        app_key,
        ..
    } = claims;
    format!("{network_id}:{chain_id}:{address}:{app_key}")
}

/// JS promises stay on the event loop of the worker, so this future can move.
async fn ask(service: u32, request: String) -> Result<Value> {
    let (tx, rx) = oneshot::channel();
    spawn_local(async move {
        let answer = async {
            let answer = JsFuture::from(ask_service(service, &request)?).await?;
            Ok::<_, JsValue>(answer.as_string().unwrap_or_default())
        };
        let _ = tx.send(answer.await.map_err(|error| format!("{error:?}")));
    });
    let answer = rx.await?.map_err(anyhow::Error::msg)?;
    Ok(serde_json::from_str(&answer)?)
}

impl Signers {
    fn refuse(&self, error: IdentityError) -> Result<Option<String>> {
        if self.strict {
            return Err(error.into());
        }
        Ok(None)
    }
    fn asked(&self) -> std::sync::MutexGuard<'_, Asked> {
        self.asked.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// An application key without an account signs for an address that follows
    /// from the key. No wallet can have it, so there is nothing to ask.
    fn is_guest(claims: &Claims) -> bool {
        claims
            .address
            .eq_ignore_ascii_case(&super::guest_address(&claims.app_key))
    }
    async fn saved(&self, slot: &str, claims: &Claims) -> Result<Option<Claims>> {
        let saved = self.store.get(PROOFS, slot).await?.value;
        let known = saved.and_then(|proof| self.issued.record(&proof).ok());
        Ok(known.filter(|known| known.same_binding(claims)))
    }
    async fn save(&self, slot: &str, credential: Value) {
        let mut batch = Commit::default();
        batch.put(PROOFS, slot, credential);
        if let Err(error) = self.store.commit(batch).await {
            // The service has it, and the next start asks again.
            super::warn(&format!("a credential was not stored: {error}"));
        }
    }
}

#[async_trait::async_trait]
impl SignerTrust for Signers {
    fn asks_again(&self) -> bool {
        self.service.is_some() && !self.strict
    }
    async fn authorize(&self, action: &Action) -> Result<Option<String>> {
        let action = json!(action);
        match self.issued.authorize_action(&action) {
            Ok(claims) => return Ok(Some(claims.address)),
            Err(IdentityError::NotAdmitted) => {}
            Err(error) => return self.refuse(error),
        }
        let claims = Claims::ordinary(&action)?;
        if claims.same_binding(&self.own) {
            return Ok(Some(claims.address));
        }
        if Self::is_guest(&claims) {
            return self.refuse(IdentityError::NotAdmitted);
        }
        let Some(service) = self.service else {
            return self.refuse(IdentityError::NotAdmitted);
        };
        let query = match switchboard_credentials_query(&claims, true) {
            Ok(query) => query,
            Err(error) => return self.refuse(error),
        };
        let slot = slot(&claims);
        if let Some(known) = self.saved(&slot, &claims).await? {
            return Ok(Some(known.address));
        }
        {
            let now = js_sys::Date::now();
            let asked = self.asked();
            let waits = |list: &BTreeMap<String, f64>| list.get(&slot).is_some_and(|at| *at > now);
            if waits(&asked.refused) {
                drop(asked);
                return self.refuse(IdentityError::NotAdmitted);
            }
            if asked.away_until > now || waits(&asked.silent) {
                return Err(IdentityError::Unavailable.into());
            }
        }
        let request = json!({
            "address":claims.address,"chainId":claims.chain_id,"appKey":claims.app_key,"query":query
        });
        let answer = ask(service, request.to_string());
        let answer = match self.stop.run_until_cancelled(answer).await {
            Some(Ok(answer)) => answer,
            Some(Err(error)) => {
                super::warn(&format!("the credentials of a signer are unknown: {error}"));
                self.asked().failed(slot);
                return Err(IdentityError::Unavailable.into());
            }
            None => return Err(IdentityError::Unavailable.into()),
        };
        let source = match answer["source"].as_str() {
            Some("rest") => RenownSource::Rest,
            _ => RenownSource::Switchboard,
        };
        let answer = issued_credential(source, &claims, &answer["body"]);
        if matches!(answer, Err(IdentityError::Unavailable)) {
            self.asked().failed(slot);
            return Err(IdentityError::Unavailable.into());
        }
        let waited = {
            let mut asked = self.asked();
            asked.failures = 0;
            asked.away_until = 0.;
            let refused = asked.refused.remove(&slot).is_some();
            let silent = !asked.silent.is_empty();
            // The service is back, so the other signers can have an answer too.
            asked.silent.clear();
            if answer.is_err() {
                let until = js_sys::Date::now() + REFUSED_MS;
                Asked::remember(&mut asked.refused, slot.clone(), until);
            }
            silent || refused && answer.is_ok()
        };
        let answer = match answer {
            Ok((known, credential)) => {
                self.issued.record(&credential)?;
                self.save(&slot, credential).await;
                Ok(Some(known.address))
            }
            Err(error) => self.refuse(error),
        };
        if waited {
            self.found.notify_one();
        }
        answer
    }
}

struct Later {
    revision: u64,
    at: f64,
    pause: f64,
}

/// Ask again for the signers without an account, and decide again about their
/// operations. A proof can come long after the operation that needs it.
pub(super) fn name_later(
    reactor: Reactor,
    signers: Arc<Signers>,
    active: Arc<tokio::sync::Mutex<()>>,
) {
    const FIRST_MS: f64 = 1_000.;
    const IDLE_MS: f64 = 60. * 60_000.;
    const MAX_PAUSE_MS: f64 = 15. * 60_000.;
    const MAX_OUTAGE_MS: f64 = 2. * 60_000.;
    let stop = signers.stop.clone();
    let sleep = |ms: f64| gloo_timers::future::TimeoutFuture::new(ms as u32);
    spawn_local(async move {
        let mut events = reactor.subscribe();
        let mut later = BTreeMap::<DocumentKey, Later>::new();
        let mut wait = FIRST_MS;
        loop {
            tokio::select! {
                biased;
                _ = stop.cancelled() => return,
                _ = signers.found.notified() => later.clear(),
                event = events.recv() => match event {
                    Err(RecvError::Closed) => return,
                    // Changes often come in groups.
                    Ok(Event::Document { .. }) | Err(_) => {
                        sleep(500.).await;
                        events = events.resubscribe();
                    }
                    Ok(_) => continue,
                },
                _ = sleep(wait) => {}
            }
            wait = IDLE_MS;
            let listed = match reactor.unnamed().await {
                Ok(listed) => listed,
                Err(error) => {
                    super::warn(&format!("the signers were not checked: {error:#}"));
                    continue;
                }
            };
            later.retain(|key, _| listed.iter().any(|entry| entry.key == *key));
            for entry in listed {
                let now = js_sys::Date::now();
                let before = later.get(&entry.key);
                let same = before.filter(|before| before.revision == entry.revision);
                if let Some(before) = same.filter(|before| before.at > now) {
                    wait = wait.min(before.at - now);
                    continue;
                }
                let pause = same.map(|before| before.pause);
                let _active = active.lock().await;
                if stop.is_cancelled() {
                    return;
                }
                match reactor.name_signers(&entry.key).await {
                    Ok(true) => {
                        later.remove(&entry.key);
                        continue;
                    }
                    Ok(false) => {}
                    Err(error) => super::warn(&format!(
                        "the signers of {} were not checked: {error:#}",
                        entry.key.document_id
                    )),
                }
                let (first, most) = match signers.asked().silent.is_empty() {
                    true => (REFUSED_MS, MAX_PAUSE_MS),
                    false => (SILENT_MS, MAX_OUTAGE_MS),
                };
                let pause = pause.map_or(first, |pause| (pause * 2.).min(most));
                let revision = entry.revision;
                let at = js_sys::Date::now() + pause;
                later.insert(
                    entry.key,
                    Later {
                        revision,
                        at,
                        pause,
                    },
                );
                wait = wait.min(pause);
            }
        }
    });
}
