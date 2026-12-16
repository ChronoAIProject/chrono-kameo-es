//! The launcher delivers one batch over private pipes after all three workers are ready.
use super::{business_policy, Request};
use chrono_kameo_es::StoreResult;
use sha2::{Digest, Sha256};
use std::{
    env,
    io::{self, BufRead, BufReader, Write},
    process::{self, Child, Command, Stdio},
};

const COUNT: usize = 3;

// A named order goes to one fixed slot. Reconciliation scans the entire database once.
fn assignments(request: &Request) -> [Option<&Request>; COUNT] {
    let key = match request {
        Request::MemoryDemo => None,
        Request::Ship(id)
        | Request::Project(id)
        | Request::Submit(id)
        | Request::Enqueue(id)
        | Request::Get(id, _) => Some(Sha256::digest(id.as_bytes())[0]),
        Request::Reconcile | Request::Consume | Request::ProjectNext => Some(0),
    };
    business_policy::assignments(key).map(|assigned| assigned.then_some(request))
}

#[tokio::main(flavor = "current_thread")]
pub(super) async fn serve() -> StoreResult<()> {
    println!("ready pid={}", process::id());
    io::stdout().flush()?;
    let mut message = String::new();
    if io::stdin().read_line(&mut message)? > 0 {
        let request: Request = serde_json::from_str(&message)?;
        println!("pid={} {request:?}", process::id());
        request.execute().await?;
    }
    Ok(())
}

struct Instance {
    child: Child,
}

impl Instance {
    fn start() -> StoreResult<Self> {
        let child = Command::new(env::current_exe()?)
            .arg("--instance")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .spawn()?;
        let mut instance = Self { child };
        // The worker emits exactly one line and then waits for its request.
        let mut ready = String::new();
        BufReader::new(instance.child.stdout.as_mut().expect("piped stdout"))
            .read_line(&mut ready)?;
        let expected = format!("ready pid={}", instance.child.id());
        if ready.trim_end() != expected {
            return Err(format!("order instance did not become ready: {ready:?}").into());
        }
        println!("{expected}");
        Ok(instance)
    }

    fn dispatch(&mut self, request: &Request) -> StoreResult<()> {
        let input = self.child.stdin.as_mut().expect("piped stdin");
        serde_json::to_writer(&mut *input, request)?;
        writeln!(input)?;
        Ok(())
    }

    fn finish(&mut self) -> StoreResult<()> {
        self.child.stdin.take();
        let mut output = self.child.stdout.take().expect("piped stdout");
        io::copy(&mut output, &mut io::stdout().lock())?;
        let status = self.child.wait()?;
        if !status.success() {
            return Err(format!(
                "order instance pid={} exited with {status}",
                self.child.id()
            )
            .into());
        }
        Ok(())
    }
}

// On partial startup or dispatch failure, close the request pipes. Let already
// dispatched work finish, including flush, before the launcher returns.
impl Drop for Instance {
    fn drop(&mut self) {
        self.child.stdin.take();
        if let Some(mut output) = self.child.stdout.take() {
            let _ = io::copy(&mut output, &mut io::stdout().lock());
        }
        let _ = self.child.wait();
    }
}

pub(super) fn run(request: Request) -> StoreResult<()> {
    let mut instances = (0..COUNT)
        .map(|_| Instance::start())
        .collect::<StoreResult<Vec<_>>>()?;
    if request == Request::MemoryDemo {
        println!("In-memory demo (state is discarded on exit)");
    }
    let jobs = assignments(&request);
    for (instance, job) in instances.iter_mut().zip(jobs) {
        if let Some(job) = job {
            instance.dispatch(job)?;
        }
    }

    // Keep idle slots ready until assigned work has completed.
    let mut result = Ok(());
    for active in [true, false] {
        for (instance, job) in instances.iter_mut().zip(jobs) {
            if job.is_some() == active {
                result = result.and(instance.finish());
            }
        }
    }
    result
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ready_pids(output: &str) -> Vec<i32> {
        output
            .lines()
            .filter_map(|line| line.strip_prefix("ready pid=")?.parse().ok())
            .filter(|pid| *pid > 0)
            .collect()
    }

    #[cfg(unix)]
    fn alive(pid: i32) -> bool {
        unsafe extern "C" {
            fn kill(pid: i32, signal: i32) -> i32;
        }
        // POSIX signal 0 checks existence without sending a signal.
        unsafe { kill(pid, 0) == 0 }
    }

    #[test]
    #[ignore = "requires TEST_ORDER_EXE built from this candidate"]
    fn default_entry_runs_three_distinct_orders() -> StoreResult<()> {
        let output = Command::new(env::var_os("TEST_ORDER_EXE").ok_or("set TEST_ORDER_EXE")?)
            .env_remove("MONGODB_URI")
            .output()?;
        assert!(
            output.status.success(),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        let stdout = String::from_utf8(output.stdout)?;
        let pids = ready_pids(&stdout);
        assert_eq!(pids.len(), 3, "{stdout}");
        assert_eq!(
            pids.iter().collect::<std::collections::HashSet<_>>().len(),
            3
        );
        for pid in pids {
            assert!(
                stdout.contains(&format!("pid={pid} MemoryDemo\nAccepted revision 1\n")),
                "{stdout}"
            );
            #[cfg(unix)]
            assert!(!alive(pid), "worker {pid} is still alive");
        }
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    #[ignore = "requires TEST_ORDER_EXE built from this candidate"]
    fn command_keeps_three_workers_alive_and_propagates_failure() -> StoreResult<()> {
        use std::{io::Read, net::TcpListener};

        // Hold MongoDB selection open while inspecting the three real workers.
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let uri = format!(
            "mongodb://{}/orders?serverSelectionTimeoutMS=3000",
            listener.local_addr()?
        );
        let mut launcher = Command::new(env::var_os("TEST_ORDER_EXE").ok_or("set TEST_ORDER_EXE")?)
            .args(["ship", "one-order"])
            .env("MONGODB_URI", uri)
            .env("ORDER_WRITE_MODE", "durable")
            .env("EVENT_STORE_PROVIDER", "mongo")
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()?;
        let mut reader = BufReader::new(launcher.stdout.take().expect("piped stdout"));
        let mut ready = String::new();
        for _ in 0..3 {
            reader.read_line(&mut ready)?;
        }
        let pids = ready_pids(&ready);
        let simultaneous = pids.iter().all(|pid| alive(*pid));
        drop(listener);
        let mut rest = String::new();
        reader.read_to_string(&mut rest)?;
        let output = launcher.wait_with_output()?;
        assert_eq!(
            pids.iter().collect::<std::collections::HashSet<_>>().len(),
            3,
            "{ready}"
        );
        assert!(
            simultaneous,
            "workers were not simultaneously live: {pids:?}"
        );
        assert!(!output.status.success(), "{rest}");
        assert_eq!(rest.matches(r#"Ship("one-order")"#).count(), 1, "{rest}");
        assert!(!rest.contains("Accepted revision"), "{rest}");
        assert!(
            String::from_utf8_lossy(&output.stderr)
                .to_lowercase()
                .contains("server selection"),
            "{}",
            String::from_utf8_lossy(&output.stderr)
        );
        assert!(
            pids.iter().all(|pid| !alive(*pid)),
            "workers remained after failure: {pids:?}"
        );
        Ok(())
    }

    #[test]
    fn every_memory_slot_works_and_each_named_request_has_one_owner() {
        let demo = Request::MemoryDemo;
        assert_eq!(assignments(&demo), [Some(&demo); COUNT]);
        for id in ["42", "", "slash/space \n\t"] {
            let ship = Request::Ship(id.into());
            let project = Request::Project(id.into());
            let writers = assignments(&ship);
            assert_eq!(writers.iter().flatten().count(), 1);
            assert_eq!(
                assignments(&project).map(|job| job.is_some()),
                writers.map(|job| job.is_some())
            );
        }
        let sync = Request::Reconcile;
        assert_eq!(assignments(&sync), [Some(&sync), None, None]);
    }
}
