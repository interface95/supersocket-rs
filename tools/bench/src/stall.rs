//! Opt-in diagnostics for the mixed benchmark. Stderr timestamps are Unix microseconds.
//! Durations are in microseconds except for the cumulative Linux counters marked `_ns`.
//! Thread IDs are Linux TIDs when available and Rust thread IDs otherwise.
//!
//! - `STALL beat time name`: heartbeat registration (runtime or dedicated worker).
//! - `STALL gap end name elapsed`: a 2 ms heartbeat sleep took at least 12 ms.
//!   This measures task scheduling, which can lag even while the OS thread runs.
//! - `STALL queue time name depth`: at least 16 tasks in the runtime's global queue.
//! - `STALL cpu time tid name runtime_ns wait_ns slices voluntary involuntary`: Linux
//!   CPU time, run queue delay, time slices and context switch counts for one thread.
//! - `STALL progress end tid elapsed`: at least 12 ms between echo requests on a thread.
//! - `STALL send end worker elapsed tid`: server broadcast traversal.
//! - `STALL map index worker`: thread handling NAME for connection `w_<index>`.
//! - `STALL burst end id elapsed`: client broadcast control interval.
//! - `STALL echo end index elapsed in_burst`: local echo taking at least 25 ms and
//!   whether it overlapped a broadcast.
//! - `STALL delivery id index elapsed`: broadcast delivery taking at least 25 ms.
//! - `STALL no-schedstat time`: Linux scheduling samples unavailable.

use std::{
    env,
    time::{Duration, Instant, SystemTime, UNIX_EPOCH},
};

pub(crate) fn enabled() -> bool {
    env::var("BENCH_STALL").as_deref() == Ok("1")
}

pub(crate) fn now() -> u64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64
}

pub(crate) fn heartbeat(name: String) {
    eprintln!("STALL beat {} {name}", now());
    let metrics = tokio::runtime::Handle::current().metrics();
    tokio::spawn(async move {
        loop {
            let start = Instant::now();
            tokio::time::sleep(Duration::from_millis(2)).await;
            let elapsed = start.elapsed().as_micros() as u64;
            let depth = metrics.global_queue_depth();
            if depth >= 16 {
                eprintln!("STALL queue {} {name} {depth}", now());
            }

            if elapsed >= 12_000 {
                eprintln!("STALL gap {} {name} {elapsed}", now());
            }
        }
    });
}

pub(crate) fn observe() {
    #[cfg(target_os = "linux")]
    if std::thread::Builder::new()
        .name("stall-observer".into())
        .spawn(sample)
        .is_err()
    {
        eprintln!("STALL no-schedstat {}", now());
    }

    #[cfg(not(target_os = "linux"))]
    eprintln!("STALL no-schedstat {}", now());
}

// Independent of Tokio. Read cumulative counters so a delayed observer doesn't lose
// run-queue waits. The observer runs until process exit, like the benchmark itself.
#[cfg(target_os = "linux")]
fn sample() {
    use std::fs;

    let mut supported = false;
    loop {
        // A failed read_dir yields no tasks, like a kernel without schedstat.
        let tasks = fs::read_dir("/proc/self/task")
            .into_iter()
            .flatten()
            .flatten();
        let mut sampled = false;
        for task in tasks {
            let path = task.path();
            let Ok(status) = fs::read_to_string(path.join("status")) else {
                continue;
            };

            let name = status
                .lines()
                .next()
                .and_then(|line| line.split_whitespace().nth(1))
                .unwrap_or("?");
            if name == "stall-observer" {
                continue;
            }

            let Ok(stat) = fs::read_to_string(path.join("schedstat")) else {
                continue;
            };

            let switches = |key: &str| {
                status
                    .lines()
                    .find_map(|line| line.strip_prefix(key))
                    .unwrap_or("-1")
                    .trim()
            };
            sampled = true;
            eprintln!(
                "STALL cpu {} {} {name} {} {} {}",
                now(),
                task.file_name().to_string_lossy(),
                stat.trim(),
                switches("voluntary_ctxt_switches:"),
                switches("nonvoluntary_ctxt_switches:")
            );
        }

        // Give up only if the first pass finds nothing. A later empty pass is transient, for
        // example while the process has run out of file descriptors.
        if !sampled && !supported {
            eprintln!("STALL no-schedstat {}", now());
            return;
        }

        supported = true;
        std::thread::sleep(Duration::from_millis(10));
    }
}

// A multi-thread heartbeat can migrate. Track actual echo progress on each OS
// thread as well. A gap can also mean no work, so correlate with the other side.
pub(crate) fn progress(at: Instant) {
    thread_local! {
        static LAST: std::cell::Cell<Option<Instant>> = const { std::cell::Cell::new(None) };
    }

    let Some(last) = LAST.replace(Some(at)) else {
        return;
    };

    let elapsed = at.duration_since(last).as_micros();
    if elapsed >= 12_000 {
        eprintln!("STALL progress {} {} {elapsed}", now(), thread_id());
    }
}

pub(crate) fn thread_id() -> String {
    std::fs::read_link("/proc/thread-self")
        .ok()
        .and_then(|path| Some(path.file_name()?.to_str()?.to_owned()))
        .unwrap_or_else(|| format!("{:?}", std::thread::current().id()))
}
