//! Bounded fixture construction. Source data is deterministic and independent
//! of Midge reads; no complete backlog or expected-value ledger is kept in RAM.

use cntryl_midge::{
    CloudProviderConfig, CloudStorageLocation, CloudWritePolicy, Engine, MemoryBudget, OpenOptions,
    TransactionMode, WriteOptions,
};
use serde::{Deserialize, Serialize};
use std::path::{Path, PathBuf};
use std::time::Duration;

pub(super) const BACKLOG_EXIT: i32 = 71;

#[derive(Clone, Debug, Serialize, Deserialize)]
pub(super) struct Profile {
    pub wal_bytes: u64,
    pub local_bytes: u64,
    pub memory_bytes: usize,
    pub value_bytes: usize,
    pub segment_bytes: usize,
    pub timeout_seconds: u64,
    #[serde(default)]
    pub memtable_bytes: Option<usize>,
}

impl Profile {
    pub fn selected() -> Vec<Self> {
        let local = number("MIDGE_QUALIFICATION_LOCAL_BYTES", 2 * 1024 * 1024);
        let profile = Self {
            wal_bytes: number("MIDGE_QUALIFICATION_WAL_BYTES", local * 3),
            local_bytes: local,
            memory_bytes: usize::try_from(number(
                "MIDGE_QUALIFICATION_MEMORY_BYTES",
                32 * 1024 * 1024,
            ))
            .expect("memory size"),
            value_bytes: usize::try_from(number("MIDGE_QUALIFICATION_VALUE_BYTES", 8 * 1024))
                .expect("value size"),
            segment_bytes: usize::try_from(number(
                "MIDGE_QUALIFICATION_SEGMENT_BYTES",
                32 * 1024 * 1024,
            ))
            .expect("segment size"),
            timeout_seconds: number("MIDGE_QUALIFICATION_TIMEOUT_SECONDS", 300),
            memtable_bytes: std::env::var("MIDGE_QUALIFICATION_MEMTABLE_BYTES")
                .ok()
                .map(|value| value.parse().expect("memtable target")),
        };
        assert!(
            profile.wal_bytes > profile.local_bytes,
            "qualification requires cloud WAL larger than local disk"
        );
        assert!(profile.value_bytes > 0 && profile.segment_bytes > profile.value_bytes);
        if std::env::var_os("MIDGE_QUALIFICATION_LOCAL_BYTES").is_some() {
            vec![profile]
        } else {
            let mut larger = profile.clone();
            larger.local_bytes *= 2;
            larger.wal_bytes *= 2;
            vec![profile, larger]
        }
    }
}

fn number(name: &str, default: u64) -> u64 {
    std::env::var(name).map_or(default, |value| {
        value.parse().expect("positive qualification number")
    })
}

#[derive(Debug, Serialize, Deserialize)]
pub(super) struct Campaign {
    pub profile: Profile,
    pub cache: PathBuf,
    pub artifacts: PathBuf,
    pub bucket: String,
    pub prefix: String,
    pub records: u64,
    pub actual_wal_bytes: u64,
}

impl Campaign {
    pub fn backlog_cache(&self) -> PathBuf {
        self.cache.with_extension("backlog")
    }

    pub fn prepare(directory: &Path, profile: Profile) -> Self {
        let id = uuid::Uuid::new_v4().to_string();
        let artifacts = std::env::var_os("MIDGE_QUALIFICATION_ARTIFACT_DIR").map_or_else(
            || directory.join("evidence"),
            |path| PathBuf::from(path).join(&id),
        );
        std::fs::create_dir_all(&artifacts).expect("artifacts directory");
        let mut campaign = Self {
            profile,
            cache: std::env::var_os("MIDGE_QUALIFICATION_CACHE_DIR").map_or_else(
                || directory.join("cache"),
                |path| PathBuf::from(path).join(&id),
            ),
            artifacts,
            // Keep namespace-wide provider work within this campaign.
            bucket: format!("midge-sqrzl-operational-{id}"),
            prefix: format!("operational/{id}/"),
            records: 0,
            actual_wal_bytes: 0,
        };
        super::super::ensure_sqrzl_s3_bucket(&campaign.bucket)
            .expect("prepare qualification bucket");
        campaign.records = campaign
            .profile
            .wal_bytes
            .div_ceil(campaign.profile.value_bytes as u64);
        campaign.actual_wal_bytes = campaign.records * campaign.profile.value_bytes as u64;
        assert!(campaign.actual_wal_bytes > campaign.profile.local_bytes);
        let config = directory.join("backlog.json");
        std::fs::write(
            &config,
            serde_json::to_vec_pretty(&campaign).expect("config JSON"),
        )
        .expect("write backlog config");
        super::run_child(&campaign, &config, "backlog", BACKLOG_EXIT);
        campaign
    }

    /// Acknowledge the seed table and a WAL-only backlog, then exit without
    /// shutdown so that no checkpoint covers the backlog.
    pub fn publish_backlog_and_exit(&self) -> ! {
        let bytes = usize::try_from(self.profile.wal_bytes).expect("backlog size");
        let provider = CloudProviderConfig::sqrzl_s3(&self.bucket);
        let options = OpenOptions::cloud(
            self.backlog_cache(),
            CloudStorageLocation::new(provider.clone(), self.prefix.clone()),
        )
        .ttl_clock(super::clock::source())
        .memory_budget(MemoryBudget::Bytes(bytes * 8 + 256 * 1024 * 1024))
        .local_storage_budget(self.profile.wal_bytes * 8 + 256 * 1024 * 1024)
        .with_memtable_size_limit(bytes * 4)
        .memtable_flush_threshold_for_testing(bytes * 4)
        .cloud_write_policy_for_testing(CloudWritePolicy {
            eventual_flush_segment_gap: u64::MAX,
            ..CloudWritePolicy::default()
        })
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO)
        .background_compaction_for_testing(false)
        .build()
        .expect("backlog writer options");
        let engine = Engine::open(options).expect("initialize native cloud metadata");
        let cf = super::super::default_cf(&engine);
        let mut tx = engine
            .begin_tx(cf.id(), TransactionMode::ReadWrite)
            .expect("seed transaction");
        tx.put(
            b"qualification-seed".to_vec(),
            b"acknowledged".to_vec(),
            None,
        )
        .expect("seed value");
        tx.commit(WriteOptions::strict())
            .expect("seed cloud acknowledgment");
        engine.flush_cf(&cf).expect("publish seed SST");
        let seed = super::super::sqrzl_selected_root(&provider, &self.prefix);
        // Recovery checkpoints whole transactions, so each must fit well inside
        // the recovering process's local disk budget.
        let limit = (self.profile.segment_bytes as u64).min(self.profile.local_bytes / 16);
        let batch = (limit / self.profile.value_bytes as u64).max(1);
        let mut index = 0;
        while index < self.records {
            let mut tx = engine
                .begin_tx(cf.id(), TransactionMode::ReadWrite)
                .expect("backlog transaction");
            for index in index..self.records.min(index + batch) {
                tx.put(key(index), value(index, self.profile.value_bytes), None)
                    .expect("backlog value");
            }
            tx.commit(WriteOptions::strict())
                .expect("backlog cloud acknowledgment");
            index += batch;
        }
        let published = super::super::sqrzl_selected_root(&provider, &self.prefix);
        assert_eq!(
            published.manifest, seed.manifest,
            "the provider must hold the backlog only in its selected WAL"
        );
        assert!(published.wal.is_some() && published.wal != seed.wal);
        eprintln!(
            "MIDGE_OPERATIONAL_FIXTURE {} WAL value bytes, {} records",
            self.actual_wal_bytes, self.records
        );
        std::process::exit(BACKLOG_EXIT);
    }

    pub fn options(&self) -> OpenOptions {
        let target = (self.profile.local_bytes / 8).min(self.profile.memory_bytes as u64 / 16);
        let target = self
            .profile
            .memtable_bytes
            .map_or(target, |bytes| bytes as u64);
        let builder = OpenOptions::cloud(
            self.cache.clone(),
            CloudStorageLocation::new(
                CloudProviderConfig::sqrzl_s3(&self.bucket),
                self.prefix.clone(),
            ),
        )
        .ttl_clock(super::clock::source())
        .memory_budget(MemoryBudget::Bytes(self.profile.memory_bytes))
        .local_storage_budget(self.profile.local_bytes)
        .with_memtable_size_limit(usize::try_from(target).expect("memtable target"))
        .target_sst_size_for_testing(usize::try_from(target).expect("SST target"))
        .lease_clock_skew_tolerance_for_testing(Duration::ZERO);
        let options = builder.clone().build().expect("campaign engine options");
        let timeout = Duration::from_secs(self.profile.timeout_seconds);
        if timeout <= options.runtime_response_timeout() {
            return options;
        }
        builder
            .runtime_response_timeout_for_testing(timeout)
            .build()
            .expect("campaign request timeout")
    }
}

pub(super) fn key(index: u64) -> Vec<u8> {
    format!("data-{index:020}").into_bytes()
}

pub(super) fn value(index: u64, length: usize) -> Vec<u8> {
    let mut random = index.wrapping_add(1).wrapping_mul(0x9e37_79b9_7f4a_7c15);
    (0..length)
        .map(|_| {
            random ^= random << 13;
            random ^= random >> 7;
            random ^= random << 17;
            random.to_le_bytes()[0]
        })
        .collect()
}
