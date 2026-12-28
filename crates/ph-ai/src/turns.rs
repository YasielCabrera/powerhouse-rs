//! How many requests to the provider run at the same time. Each one can wait
//! long and keeps its body meanwhile.
use std::{
    collections::HashMap,
    sync::{Arc, Mutex, MutexGuard, PoisonError},
};

pub(crate) const OF_ACCOUNT: usize = 16;
pub(crate) const OF_ALL: usize = 256;

/// The requests of each account that has one.
#[derive(Clone, Default)]
pub(crate) struct Turns(Arc<Mutex<HashMap<String, usize>>>);

/// The place of one request. Dropping it lets the next one in.
pub(crate) struct Turn {
    turns: Turns,
    account: String,
}
#[derive(Debug, PartialEq, Eq)]
pub(crate) enum Full {
    Account,
    Server,
}
impl Turns {
    fn running(&self) -> MutexGuard<'_, HashMap<String, usize>> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
    /// Callers without an account are one account with an empty name.
    pub fn take(&self, account: &str) -> Result<Turn, Full> {
        let account = account.to_ascii_lowercase();
        let mut running = self.running();
        if running.get(&account).is_some_and(|own| *own >= OF_ACCOUNT) {
            return Err(Full::Account);
        }
        if running.values().sum::<usize>() >= OF_ALL {
            return Err(Full::Server);
        }
        *running.entry(account.clone()).or_default() += 1;
        drop(running);
        Ok(Turn {
            turns: self.clone(),
            account,
        })
    }
}
impl Drop for Turn {
    fn drop(&mut self) {
        let mut running = self.turns.running();
        if let Some(own) = running.get_mut(&self.account) {
            *own -= 1;
            if *own == 0 {
                running.remove(&self.account);
            }
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn an_account_and_the_server_have_a_number_of_requests() {
        let turns = Turns::default();
        let take = |account: usize| turns.take(&format!("0xA{account}"));
        let mut all: Vec<_> = (0..OF_ALL).map(|n| take(n / OF_ACCOUNT).unwrap()).collect();
        assert_eq!(take(0).err(), Some(Full::Account));
        assert_eq!(turns.take("0xa0").err(), Some(Full::Account));
        assert_eq!(take(OF_ALL).err(), Some(Full::Server));
        // The end of a request makes room for its account and for the others.
        drop(all.remove(0));
        let other = take(OF_ALL).unwrap();
        assert_eq!(take(0).err(), Some(Full::Server));
        drop(other);
        assert!(take(0).is_ok());
        drop(all);
        assert!(turns.running().is_empty());
    }
}
