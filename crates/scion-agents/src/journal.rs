//! An append-only, fsynced JSON-lines journal.
//!
//! Every state change of the coordinator and the message board is one line. A record is
//! durable once [`Journal::append`] returns: the line is written and `sync_data` has
//! completed. Opening a journal replays every complete record; a torn final line (a crash
//! mid-write) is truncated away, so a record is either wholly present or absent.

use crate::AgentError;
use serde::Serialize;
use serde::de::DeserializeOwned;
use std::fs::{File, OpenOptions};
use std::io::{BufRead, BufReader, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};

/// An open journal.
#[derive(Debug)]
pub struct Journal {
    path: PathBuf,
    file: File,
    records: u64,
}

impl Journal {
    /// Open (creating if absent) the journal at `path` and replay its records in order.
    pub fn open<T: DeserializeOwned>(path: &Path) -> Result<(Journal, Vec<T>), AgentError> {
        if let Some(dir) = path.parent() {
            std::fs::create_dir_all(dir).map_err(|e| AgentError::io("create journal dir", e))?;
        }
        let mut file = OpenOptions::new()
            .create(true)
            .read(true)
            .append(true)
            .open(path)
            .map_err(|e| AgentError::io("open journal", e))?;
        let mut out = Vec::new();
        let mut good: u64 = 0;
        {
            let mut reader = BufReader::new(&mut file);
            let mut line = String::new();
            loop {
                line.clear();
                let n = reader
                    .read_line(&mut line)
                    .map_err(|e| AgentError::io("read journal", e))?;
                if n == 0 || !line.ends_with('\n') {
                    break;
                }
                match serde_json::from_str::<T>(line.trim_end()) {
                    Ok(r) => out.push(r),
                    // A complete but unparsable line is corruption, not a torn write.
                    Err(e) => {
                        return Err(AgentError::Corrupt(format!(
                            "{}: record {} at byte {good}: {e}",
                            path.display(),
                            out.len() + 1
                        )));
                    }
                }
                good += n as u64;
            }
        }
        let len = file
            .seek(SeekFrom::End(0))
            .map_err(|e| AgentError::io("seek journal", e))?;
        if len != good {
            // Torn tail from a crash during append: drop the partial record.
            file.set_len(good)
                .map_err(|e| AgentError::io("truncate torn journal tail", e))?;
            file.sync_data()
                .map_err(|e| AgentError::io("sync journal", e))?;
        }
        let records = out.len() as u64;
        Ok((
            Journal {
                path: path.to_path_buf(),
                file,
                records,
            },
            out,
        ))
    }

    /// Append one record and wait until it is on stable storage.
    pub fn append<T: Serialize>(&mut self, rec: &T) -> Result<(), AgentError> {
        let mut line =
            serde_json::to_vec(rec).map_err(|e| AgentError::Corrupt(format!("encode: {e}")))?;
        line.push(b'\n');
        self.file
            .write_all(&line)
            .map_err(|e| AgentError::io("append journal", e))?;
        self.file
            .sync_data()
            .map_err(|e| AgentError::io("sync journal", e))?;
        self.records += 1;
        Ok(())
    }

    /// Records written so far, including replayed ones.
    pub fn len(&self) -> u64 {
        self.records
    }

    /// Whether the journal holds no record.
    pub fn is_empty(&self) -> bool {
        self.records == 0
    }

    /// The journal file.
    pub fn path(&self) -> &Path {
        &self.path
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;

    #[test]
    fn replays_and_truncates_a_torn_tail() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j.jsonl");
        {
            let (mut j, r) = Journal::open::<u32>(&p).unwrap();
            assert!(r.is_empty());
            j.append(&1u32).unwrap();
            j.append(&2u32).unwrap();
        }
        // Simulate a crash mid-append.
        let mut f = OpenOptions::new().append(true).open(&p).unwrap();
        f.write_all(b"3").unwrap();
        drop(f);
        let (mut j, r) = Journal::open::<u32>(&p).unwrap();
        assert_eq!(r, vec![1, 2]);
        j.append(&4u32).unwrap();
        drop(j);
        let (_, r) = Journal::open::<u32>(&p).unwrap();
        assert_eq!(r, vec![1, 2, 4]);
    }

    #[test]
    fn complete_garbage_line_is_corruption() {
        let dir = tempfile::tempdir().unwrap();
        let p = dir.path().join("j.jsonl");
        std::fs::write(&p, b"1\nnot json\n").unwrap();
        assert!(matches!(
            Journal::open::<u32>(&p),
            Err(AgentError::Corrupt(_))
        ));
    }
}
