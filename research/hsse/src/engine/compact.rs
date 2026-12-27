use super::pack::{Purpose, Slab};
use super::{Engine, Layout};
use crate::{Error, Query, Result, Router, Trainer};
use std::collections::{BTreeMap, BTreeSet};

impl Engine {
    /// # Errors
    /// Returns an error if a source strip fails verification or publication fails.
    pub fn compact(&mut self, layout: Layout, trainer: &Trainer) -> Result<()> {
        let snapshot = self.snapshot(0);
        let mut reader = Query::new(&snapshot, Router::Directory);
        let mut view = (*self.current).clone();
        let mut partitions = BTreeMap::<_, Vec<_>>::new();
        for (key, entry) in &view.directory {
            let part = (self.config.partition)(key);
            partitions
                .entry(part)
                .or_default()
                .push((key.clone(), entry.current()));
        }
        let mut slab = Slab::default();
        let mut observed = BTreeSet::new();
        for (part, keys) in partitions {
            let rewrite = self.layout != Some(layout) || self.dirty.contains(&part);
            if keys.iter().any(|(key, _)| trainer.frequency(key) > 0) {
                observed.insert(part);
            }
            // A partition whose last observation expired needs one final
            // pass to restore key order or retire its read copies.
            if !rewrite && !observed.contains(&part) && !self.observed.contains(&part) {
                continue;
            }
            let mut records = Vec::with_capacity(keys.len());
            let mut copies = Vec::new();
            for (key, loc) in keys {
                let entry = view.directory.get_mut(&key).ok_or(Error::Corrupt)?;
                let eligible = layout == Layout::Dual
                    && trainer.frequency(&key) != 0
                    && !view
                        .ranges
                        .iter()
                        .any(|range| range.seq >= loc.seq && range.covers(&key));
                if !eligible {
                    entry.copy = None;
                }
                if rewrite || layout == Layout::Single || eligible {
                    let record = reader.record(&key, loc)?;
                    if eligible && record.value.is_some() {
                        copies.push(record.clone());
                    } else {
                        entry.copy = None;
                    }
                    if rewrite || layout == Layout::Single {
                        records.push(record.clone());
                    }
                }
            }
            if layout == Layout::Single {
                slab.pack(records, Some(trainer), &view, Purpose::Replace)?;
            } else {
                if rewrite {
                    slab.pack(records, None, &view, Purpose::Replace)?;
                }
                slab.pack(copies, Some(trainer), &view, Purpose::Copy)?;
            }
        }
        self.publish(view, slab)?;
        self.layout = Some(layout);
        self.dirty.clear();
        self.observed = observed;
        Ok(())
    }
}
