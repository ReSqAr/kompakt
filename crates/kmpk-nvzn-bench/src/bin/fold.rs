//! How fast the fold is on its own: a log that is already there, folded
//! from the start, with nothing else running.

#![forbid(unsafe_code)]
#![allow(clippy::print_stdout, reason = "the figures are the output")]
#![allow(
    clippy::expect_used,
    clippy::unwrap_used,
    reason = "a benchmark stops on the first failure"
)]
#![allow(unused_crate_dependencies, reason = "shared with the library half")]

use bytes::Bytes;
use bytesize::ByteSize;
use clap::Parser;
use crossbeam_combinators::{Channel, Finite, Infinite};
use futures::FutureExt;
use nvzn::{
    Dispatcher, Projection, ProjectionId, ProjectionTypeId, Ref, StoreConfig, Tenant, View, Write,
};
use serde::{Deserialize, Serialize};
use std::fmt::Write as _;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};
use tokio_util::sync::CancellationToken;
use zslg::{Data, DataId, Hlc, LogApiError, LogIndex, StableLogEvent, UnstableEvent};

#[derive(Debug, Serialize, Deserialize, Clone)]
struct DepositV1 {
    account: u64,
    amount: u64,
    memo: String,
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct ClosedV1 {
    account: u64,
}

nvzn::define_events! {
    event::Event = {
        event 1 := Deposit {
            version 1 => DepositV1
        }

        event 2 := Closed {
            version 1 => ClosedV1
        }
    } subsets {
        AccountEvent := Deposit | Closed,
    }
}

#[derive(Debug, Serialize, Deserialize, Clone)]
struct Account {
    id: u64,
    balance: u64,
    deposits: u64,
    note: String,
}

fn account(id: u64) -> Ref<Account> {
    Ref::new(ProjectionId::from_u128(u128::from(id)))
}

impl Projection for Account {
    type Event<'a> = event::AccountEvent<'a>;
    const TYPE_ID: ProjectionTypeId = ProjectionTypeId::from_string_hash("Account", 0);

    fn id(&self) -> Ref<Self> {
        account(self.id)
    }

    fn next(event: &event::AccountEvent, view: &View<'_>) -> Result<Vec<Write<Self>>, nvzn::Error> {
        match event {
            event::AccountEvent::Deposit(d) => {
                let was = view.get(account(d.account))?;
                let (balance, deposits) = was.map_or((0, 0), |a| (a.balance, a.deposits));
                Ok(vec![Write::Set(Account {
                    id: d.account,
                    balance: balance.wrapping_add(d.amount),
                    deposits: deposits.saturating_add(1),
                    note: d.memo.clone(),
                })])
            }
            event::AccountEvent::Closed(c) => Ok(vec![Write::Delete(account(c.account))]),
        }
    }
}

#[derive(Parser, Debug, Clone)]
struct Args {
    #[arg(long, default_value_t = 1_000_000)]
    events: u64,
    #[arg(long, default_value_t = 100_000)]
    accounts: u64,
    /// Bytes of text in every event, kept in the row.
    #[arg(long, default_value_t = 200)]
    memo_bytes: usize,
    #[arg(long, default_value_t = 32)]
    rows_memory_mib: u64,
    /// SST files the store keeps open; -1 for all. Derived from the memory if unset.
    #[arg(long, allow_hyphen_values = true)]
    open_files: Option<i32>,
    /// Memory for rows the fold keeps at hand, MiB.
    #[arg(long, default_value_t = 0)]
    row_cache_mib: u64,
    /// Threads reading ahead of the fold.
    #[arg(long, default_value_t = 0)]
    fold_readers: usize,
    /// Fold each burst without first fetching its rows in one batched read.
    #[arg(long)]
    no_fold_prefetch: bool,
    /// How many accounts take nine deposits in ten; all of them if unset.
    #[arg(long)]
    hot_accounts: Option<u64>,
    /// SST target size, MiB. Derived from the memory if unset.
    #[arg(long)]
    file_mib: Option<u64>,
}

/// A log that is all there: what was written to it, in order.
#[derive(Default)]
struct Canned {
    blobs: Mutex<Vec<Bytes>>,
}

fn id_of(n: u64) -> DataId {
    let mut bytes = [0u8; 32];
    bytes[..8].copy_from_slice(&n.saturating_add(1).to_be_bytes());
    DataId::from_bytes(bytes)
}

#[async_trait::async_trait]
impl zslg::Writer for Canned {
    async fn write(&self, blob: Bytes) -> Result<DataId, LogApiError> {
        let mut blobs = self.blobs.lock().expect("blobs");
        blobs.push(blob);
        Ok(id_of(
            u64::try_from(blobs.len()).unwrap_or(0).saturating_sub(1),
        ))
    }
}

#[async_trait::async_trait]
impl zslg::Reader for Canned {
    async fn sync(&self) -> Result<(), LogApiError> {
        Ok(())
    }

    fn stable_watermark(&self) -> Option<Hlc> {
        None
    }

    fn hlc_now(&self) -> Hlc {
        Hlc::ZERO
    }

    fn subscribe_stable_log(&self, after: Option<LogIndex>) -> zslg::StableStream {
        let (tx, rx) = crossbeam_channel::bounded(4096);
        let blobs = self.blobs.lock().expect("blobs").clone();
        let from = after.map_or(0, |i| i.raw().saturating_add(1));
        std::thread::spawn(move || {
            for (n, blob) in (0u64..).zip(blobs) {
                if n < from {
                    continue;
                }
                let event = StableLogEvent::Appended {
                    index: LogIndex(n),
                    data: Data {
                        data_id: id_of(n),
                        blob,
                    },
                };
                if tx.send(Ok(event)).is_err() {
                    return;
                }
                if n % 64 == 63
                    && tx
                        .send(Ok(StableLogEvent::Watermark(id_of(n).hlc())))
                        .is_err()
                {
                    return;
                }
            }
            let _ = tx.send(Ok(StableLogEvent::Watermark(Hlc::from_bytes(
                u64::MAX.to_be_bytes(),
            ))));
            // Hold the stream open: the log is infinite, just quiet.
            std::thread::sleep(Duration::from_secs(3600));
        });
        zslg::StableStream::new(Channel::from_infinite(rx, "canned"), after)
    }

    fn unstable_tail(&self) -> Channel<Result<Data, LogApiError>, Finite> {
        Channel::from_vec(Vec::new())
    }

    fn subscribe_unstable_tail(&self) -> Channel<Result<UnstableEvent, LogApiError>, Infinite> {
        let (tx, rx) = crossbeam_channel::unbounded();
        std::mem::forget(tx);
        Channel::from_infinite(rx, "canned unstable")
    }
}

fn rss_mib(field: &str) -> f64 {
    let status = std::fs::read_to_string("/proc/self/status").unwrap_or_default();
    let kb = status
        .lines()
        .find(|l| l.starts_with(field))
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|v| v.parse::<f64>().ok())
        .unwrap_or(0.0);
    kb / 1024.0
}

#[tokio::main(flavor = "multi_thread", worker_threads = 2)]
async fn main() {
    let args = Args::parse();
    let temp = tempfile::tempdir_in(".").expect("tempdir");
    let log = Arc::new(Canned::default());
    let mut config = StoreConfig::new(temp.path().join("rows"));
    config.memory = ByteSize::from_mib(args.rows_memory_mib);
    config.max_open_files = args.open_files;
    config.row_cache = ByteSize::from_mib(args.row_cache_mib);
    config.fold_readers = args.fold_readers;
    config.fold_prefetch = !args.no_fold_prefetch;
    config.target_file_size = args.file_mib.map(ByteSize::from_mib);
    let token = CancellationToken::new();
    let mut dispatcher = Dispatcher::new(&config, log.clone(), log.clone(), &token)
        .boxed()
        .await
        .expect("dispatcher");
    let mut manager = dispatcher.new_handler(Tenant::new("bench", 0));
    manager.register::<Account>().expect("register");
    let (writer, reader) = manager.finalise().expect("finalise");

    // Text that does not compress much, so that the rows fill files.
    let memo = |i: u64| -> String {
        let mut x = i.wrapping_mul(0x9E37_79B9_7F4A_7C15) | 1;
        let mut text = String::with_capacity(args.memo_bytes);
        while text.len() < args.memo_bytes {
            x ^= x << 13;
            x ^= x >> 7;
            x ^= x << 17;
            let _ = write!(text, "{x:016x}");
        }
        text.truncate(args.memo_bytes);
        text
    };
    for n in 0..args.events {
        let draw = n.wrapping_mul(0x9E37_79B9_7F4A_7C15);
        let among = match args.hot_accounts {
            Some(hot) if n % 10 != 0 => hot.max(1),
            _ => args.accounts,
        };
        let deposit = DepositV1 {
            account: (draw >> 8) % among,
            amount: 1,
            memo: memo(n),
        };
        writer.write(&[deposit.into()]).await.expect("write");
    }
    let log_rss = rss_mib("VmRSS:");

    let started = Instant::now();
    let handle = dispatcher.finalise().await.expect("fold");
    let mut folded = reader.folded_watermark();
    let end = Hlc::from_bytes(u64::MAX.to_be_bytes());
    let _ = folded.wait_for(|w| w.is_some_and(|w| w >= end)).await;
    let took = started.elapsed().as_secs_f64();

    let snapshot = reader.snapshot().expect("snapshot");
    let read = Instant::now();
    let mut found = 0u64;
    for n in 0..100_000u64 {
        let id = n.wrapping_mul(0xD6E8_FEB8_6659_FD93) % args.accounts;
        found = found.saturating_add(u64::from(snapshot.get(account(id)).expect("get").is_some()));
    }
    let per_read = read.elapsed().as_secs_f64() * 1e6 / 100_000.0;
    #[allow(clippy::cast_precision_loss, reason = "a rate for display")]
    let rate = args.events as f64 / took;
    println!(
        "nvzn fold: {} events over {} accounts, {} B memo, {} MiB for rows",
        args.events, args.accounts, args.memo_bytes, args.rows_memory_mib
    );
    println!(
        "  {rate:.0} events/s ({took:.1}s)   rss {:.0} MiB, of which the canned log {log_rss:.0} MiB (peak {:.0} MiB)",
        rss_mib("VmRSS:"),
        rss_mib("VmHWM:")
    );
    println!("  point read {per_read:.1} us ({found} of 100000 found)");
    let files = std::fs::read_dir(temp.path().join("rows")).map_or(0, |d| {
        d.filter_map(Result::ok)
            .filter(|e| e.path().extension().is_some_and(|x| x == "sst"))
            .count()
    });
    println!(
        "  {files} SST files; open files {:?}, row cache {} MiB, readers {}, hot accounts {:?}",
        args.open_files, args.row_cache_mib, args.fold_readers, args.hot_accounts
    );
    let rows = snapshot.select::<Account>().collect().expect("rows");
    let deposits: u64 = rows.iter().map(|a| a.deposits).sum();
    println!(
        "  check: {} accounts hold {deposits} deposits (expected {})",
        rows.len(),
        args.events
    );
    assert_eq!(deposits, args.events, "the fold lost or repeated a deposit");
    drop(handle);
    std::process::exit(0);
}
