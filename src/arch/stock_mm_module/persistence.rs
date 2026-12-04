use std::{
    fs::{File, OpenOptions},
    io::{Read, Write},
    path::{Path, PathBuf},
    sync::Arc,
};

use fs2::FileExt;
use serde::{Serialize, de::DeserializeOwned};

use super::state::{AccountEvent, Engine};

#[derive(Debug, Clone)]
pub struct Journal {
    path: PathBuf,
    _process_lock: Arc<File>,
}

impl Journal {
    pub fn open(path: impl AsRef<Path>) -> std::io::Result<Self> {
        let path = path.as_ref().to_path_buf();
        if let Some(parent) = path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let lock_path = path.with_extension(format!(
            "{}lock",
            path.extension()
                .map(|s| format!("{}.", s.to_string_lossy()))
                .unwrap_or_default()
        ));
        if let Some(parent) = lock_path.parent() {
            std::fs::create_dir_all(parent)?;
        }
        let process_lock = OpenOptions::new()
            .create(true)
            .read(true)
            .write(true)
            .open(lock_path)?;
        process_lock.try_lock_exclusive()?;
        let mut journal_file = OpenOptions::new()
            .create(true)
            .write(true)
            .read(true)
            .open(&path)?;
        let mut journal_bytes = Vec::new();
        journal_file.read_to_end(&mut journal_bytes)?;
        let valid_len = journal_bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |index| (index + 1) as u64);
        if valid_len < journal_bytes.len() as u64 {
            journal_file.set_len(valid_len)?;
            journal_file.sync_data()?;
        }
        Ok(Self {
            path,
            _process_lock: Arc::new(process_lock),
        })
    }

    pub fn replay(&mut self) -> Result<Engine, String> {
        let mut file = File::open(&self.path).map_err(|e| e.to_string())?;
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).map_err(|e| e.to_string())?;
        let mut engine = Engine::default();
        let complete_len = bytes
            .iter()
            .rposition(|byte| *byte == b'\n')
            .map_or(0, |index| index + 1);
        for (line_no, line) in bytes[..complete_len]
            .split(|byte| *byte == b'\n')
            .enumerate()
        {
            let line = std::str::from_utf8(line)
                .map_err(|e| format!("journal line {} is not UTF-8: {e}", line_no + 1))?;
            if line.trim().is_empty() {
                continue;
            }
            let event: AccountEvent = serde_json::from_str(&line)
                .map_err(|e| format!("journal line {}: {e}", line_no + 1))?;
            engine
                .apply(&event)
                .map_err(|e| format!("journal line {}: {e}", line_no + 1))?;
        }
        Ok(engine)
    }

    pub fn append(&self, event: &AccountEvent) -> Result<(), String> {
        let line = serde_json::to_string(event).map_err(|e| e.to_string())?;
        let mut file = OpenOptions::new()
            .create(true)
            .append(true)
            .open(&self.path)
            .map_err(|e| e.to_string())?;
        writeln!(file, "{line}").map_err(|e| e.to_string())?;
        file.sync_data().map_err(|e| e.to_string())
    }
}

pub fn decode<T: DeserializeOwned>(line: &str) -> Result<T, String> {
    serde_json::from_str(line).map_err(|e| e.to_string())
}

pub fn encode<T: Serialize>(value: &T) -> Result<String, String> {
    serde_json::to_string(value).map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::arch::stock_mm_module::state::AccountEvent;
    use rust_decimal::Decimal;

    #[test]
    fn journal_replays_pair_after_reopen() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account.jsonl");
        {
            let journal = Journal::open(&path).unwrap();
            journal
                .append(&AccountEvent::PairCreated {
                    id: 10,
                    instrument: "@110".into(),
                    quantity: Decimal::from(2),
                    spread_bps: 2,
                    timestamp_us: 1,
                })
                .unwrap();
        }
        let mut journal = Journal::open(&path).unwrap();
        assert_eq!(journal.replay().unwrap().pairs.len(), 1);
    }

    #[test]
    fn only_one_process_can_own_the_account_journal() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account.jsonl");
        let _first = Journal::open(&path).unwrap();
        assert!(Journal::open(&path).is_err());
    }

    #[test]
    fn interrupted_partial_record_is_removed_before_append() {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().join("account.jsonl");
        std::fs::write(&path, b"{\"incomplete\":").unwrap();
        let mut journal = Journal::open(&path).unwrap();
        assert!(journal.replay().unwrap().pairs.is_empty());
        assert_eq!(std::fs::metadata(&path).unwrap().len(), 0);
    }
}
