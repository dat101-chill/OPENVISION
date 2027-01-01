//! Private Windows transport. The broker supplies a fixed adapter command, one
//! request at a time and a bounded guard. No DB objects enter the I/O threads.
use std::{
    cell::OnceCell,
    ffi::OsString,
    fs::{File, TryLockError},
    io::{BufRead, BufReader, Read, Write},
    os::windows::{
        ffi::OsStringExt,
        fs::OpenOptionsExt,
        io::{AsRawHandle, FromRawHandle, OwnedHandle, RawHandle},
        process::{ChildExt, CommandExt},
    },
    path::{Path, PathBuf},
    process::{Child, ChildStdin, ChildStdout, Command, ExitStatus, Stdio},
    ptr::{null, null_mut},
    sync::mpsc::{Receiver, RecvTimeoutError, SyncSender, sync_channel},
    thread,
    time::{Duration, Instant},
};
use windows_sys::Win32::{
    Foundation::WAIT_TIMEOUT,
    System::{
        JobObjects::{
            AssignProcessToJobObject, CreateJobObjectW, IsProcessInJob,
            JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE, JOBOBJECT_BASIC_ACCOUNTING_INFORMATION,
            JOBOBJECT_EXTENDED_LIMIT_INFORMATION, JobObjectBasicAccountingInformation,
            JobObjectExtendedLimitInformation, QueryInformationJobObject, SetInformationJobObject,
            TerminateJobObject,
        },
        Threading::{
            CREATE_NO_WINDOW, CREATE_SUSPENDED, OpenProcess, PROCESS_NAME_WIN32,
            PROCESS_QUERY_LIMITED_INFORMATION, PROCESS_SYNCHRONIZE, QueryFullProcessImageNameW,
            ResumeThread, WaitForSingleObject,
        },
    },
};

const HOST_LOCK: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/../.vision-inference.lock");
const POLL: Duration = Duration::from_millis(40);
const KILL_WAIT: Duration = Duration::from_secs(2);

/// Fixed, payload-free failure categories. Never expose adapter stderr or stdout.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum Fault {
    #[error("inference slot busy")]
    Busy,
    #[error("inference slot quarantined")]
    Quarantined,
    #[error("adapter startup failed")]
    Start,
    #[error("adapter deadline exceeded")]
    Timeout,
    #[error("review guard cancelled")]
    Cancelled,
    #[error("adapter I/O failed")]
    Io,
    #[error("invalid adapter frame")]
    Frame,
    #[error("adapter exited unexpectedly")]
    Crash,
}

/// The OS lock covers concurrent workers. A nonempty marker outlives an
/// unverified shutdown, including a host crash that drops all kernel locks.
#[must_use]
pub struct HostLock(File);

impl HostLock {
    pub fn acquire() -> Result<Self, Fault> {
        Self::acquire_at(Path::new(HOST_LOCK))
    }

    fn acquire_at(path: &Path) -> Result<Self, Fault> {
        let mut file = File::options()
            .read(true)
            .write(true)
            .create(true)
            .truncate(false)
            .share_mode(3) // FILE_SHARE_READ | FILE_SHARE_WRITE, deny replacement
            .open(path)
            .map_err(|_| Fault::Io)?;
        file.try_lock().map_err(|err| match err {
            TryLockError::WouldBlock => Fault::Busy,
            TryLockError::Error(_) => Fault::Io,
        })?;
        if file.metadata().map_err(|_| Fault::Io)?.len() != 0 {
            return Err(Fault::Quarantined);
        }
        file.write_all(b"owned\n")
            .and_then(|_| file.sync_all())
            .map_err(|_| Fault::Quarantined)?;
        Ok(Self(file))
    }

    /// Only call after verifying exit or proving that nothing was spawned.
    /// Dropping a bare HostLock without release deliberately retains the marker.
    pub fn release(self) -> Result<(), Fault> {
        self.0
            .set_len(0)
            .and_then(|_| self.0.sync_all())
            .map_err(|_| Fault::Quarantined)
    }
}

struct Job(OwnedHandle);

impl Job {
    fn new() -> Result<Self, Fault> {
        // SAFETY: null attributes and name create an unnamed, non-inheritable
        // job. Only the owning handle is transferred to Rust on success.
        let raw = unsafe { CreateJobObjectW(null(), null()) };
        if raw.is_null() {
            return Err(Fault::Start);
        }
        let job = Self(unsafe { OwnedHandle::from_raw_handle(raw) });
        let mut limits = JOBOBJECT_EXTENDED_LIMIT_INFORMATION::default();
        limits.BasicLimitInformation.LimitFlags = JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE;
        // SAFETY: valid handle and initialized struct of the requested type.
        let ok = unsafe {
            SetInformationJobObject(
                raw,
                JobObjectExtendedLimitInformation,
                (&raw const limits).cast(),
                size_of_val(&limits) as u32,
            )
        };
        if ok == 0 { Err(Fault::Start) } else { Ok(job) }
    }

    fn contains(&self, process: RawHandle) -> bool {
        let mut member = 0;
        // SAFETY: caller holds the process open for this query.
        let ok = unsafe { IsProcessInJob(process, self.0.as_raw_handle(), &mut member) };
        ok != 0 && member != 0
    }

    fn attach(&self, child: &Child) -> bool {
        // SAFETY: both handles stay owned during assignment. Do not resume a
        // process if nesting is forbidden or membership cannot be proven.
        let ok = unsafe { AssignProcessToJobObject(self.0.as_raw_handle(), child.as_raw_handle()) };
        ok != 0 && self.contains(child.as_raw_handle())
    }

    fn empty(&self) -> Result<bool, Fault> {
        let mut counts = JOBOBJECT_BASIC_ACCOUNTING_INFORMATION::default();
        // SAFETY: the output buffer lives across the query and matches its class.
        let ok = unsafe {
            QueryInformationJobObject(
                self.0.as_raw_handle(),
                JobObjectBasicAccountingInformation,
                (&raw mut counts).cast(),
                size_of_val(&counts) as u32,
                null_mut(),
            )
        };
        if ok == 0 {
            Err(Fault::Quarantined)
        } else {
            Ok(counts.ActiveProcesses == 0)
        }
    }

    fn terminate(&self) {
        // SAFETY: only this private job can be targeted. The caller must
        // independently verify exit, even if Windows reports success here.
        unsafe { TerminateJobObject(self.0.as_raw_handle(), 1) };
    }
}

fn live(handle: &OwnedHandle) -> bool {
    // SAFETY: process handles below include SYNCHRONIZE. No blocking wait.
    unsafe { WaitForSingleObject(handle.as_raw_handle(), 0) == WAIT_TIMEOUT }
}

fn live_handle(pid: u32) -> Option<OwnedHandle> {
    // SAFETY: open query-only plus SYNCHRONIZE, with no handle inheritance.
    // A reported PID never grants permission to terminate a process.
    let raw = unsafe {
        OpenProcess(
            PROCESS_QUERY_LIMITED_INFORMATION | PROCESS_SYNCHRONIZE,
            0,
            pid,
        )
    };
    if raw.is_null() {
        return None;
    }
    let handle = unsafe { OwnedHandle::from_raw_handle(raw) };
    live(&handle).then_some(handle)
}

enum Event {
    Reply(Vec<u8>),
    Eof,
}

fn exchange(
    input: &mut ChildStdin,
    output: &mut BufReader<ChildStdout>,
    mut request: Vec<u8>,
) -> Result<Event, Fault> {
    request.push(b'\n');
    input
        .write_all(&request)
        .and_then(|_| input.flush())
        .map_err(|_| Fault::Io)?;
    let mut response = Vec::new();
    Read::by_ref(output)
        .take(65_536)
        .read_until(b'\n', &mut response)
        .map_err(|_| Fault::Io)?;
    if response.is_empty() {
        return Err(Fault::Crash);
    }
    if response.pop() != Some(b'\n') || response.is_empty() || !output.buffer().is_empty() {
        return Err(Fault::Frame);
    }
    Ok(Event::Reply(response))
}

// All potentially blocking pipe operations stay on this thread. It holds no
// process/job/lock handles and cannot release the slot or signal another session.
fn transport(
    mut input: ChildStdin,
    output: ChildStdout,
    requests: Receiver<Vec<u8>>,
    replies: SyncSender<Result<Event, Fault>>,
) {
    let mut output = BufReader::new(output);
    for request in requests {
        let response = exchange(&mut input, &mut output, request);
        let failed = response.is_err();
        if replies.send(response).is_err() || failed {
            return;
        }
    }
    drop(input);
    let eof = match output.read(&mut [0]) {
        Ok(0) => Ok(Event::Eof),
        Ok(_) => Err(Fault::Frame),
        Err(_) => Err(Fault::Io),
    };
    let _ = replies.send(eof);
}

pub(crate) struct Supervisor {
    job: Job,
    child: Child,
    model: OnceCell<(u32, OwnedHandle)>,
    slot: Option<HostLock>,
    requests: Option<SyncSender<Vec<u8>>>,
    replies: Receiver<Result<Event, Fault>>,
}

impl Supervisor {
    pub(crate) fn start(command: Command, deadline: Instant) -> Result<Self, Fault> {
        Self::start_at(PathBuf::from(HOST_LOCK), command, deadline)
    }

    fn start_at(path: PathBuf, command: Command, deadline: Instant) -> Result<Self, Fault> {
        if Instant::now() >= deadline {
            return Err(Fault::Timeout);
        }
        // CreateProcess may block. A late setup can only drop a suspended
        // child. The waiting thread is the only one allowed to resume it.
        let (send, receive) = sync_channel(1);
        thread::Builder::new()
            .spawn(move || {
                let _ = send.send(Self::prepare(&path, command));
            })
            .map_err(|_| Fault::Start)?;
        let supervisor = receive
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|err| match err {
                RecvTimeoutError::Timeout => Fault::Timeout,
                RecvTimeoutError::Disconnected => Fault::Start,
            })??;
        if Instant::now() >= deadline {
            supervisor.abort()?;
            return Err(Fault::Timeout);
        }
        // SAFETY: main thread is borrowed from our owned child. A previous
        // suspend count of exactly one confirms the expected initial state.
        if unsafe { ResumeThread(supervisor.child.main_thread_handle().as_raw_handle()) } != 1 {
            supervisor.abort()?;
            return Err(Fault::Start);
        }
        Ok(supervisor)
    }

    fn prepare(path: &Path, mut command: Command) -> Result<Self, Fault> {
        let job = Job::new()?;
        let slot = HostLock::acquire_at(path)?;
        let child = command
            .creation_flags(CREATE_SUSPENDED | CREATE_NO_WINDOW)
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::null())
            .spawn();
        let Ok(mut child) = child else {
            slot.release()?;
            return Err(Fault::Start);
        };
        let (requests, incoming) = sync_channel(1);
        let (outgoing, replies) = sync_channel(1);
        let input = child.stdin.take();
        let output = child.stdout.take();
        let supervisor = Self {
            job,
            child,
            model: OnceCell::new(),
            slot: Some(slot),
            requests: Some(requests),
            replies,
        };
        if !supervisor.job.attach(&supervisor.child) {
            supervisor.abort()?;
            return Err(Fault::Start);
        }
        let (Some(input), Some(output)) = (input, output) else {
            supervisor.abort()?;
            return Err(Fault::Start);
        };
        if thread::Builder::new()
            .spawn(move || transport(input, output, incoming, outgoing))
            .is_err()
        {
            supervisor.abort()?;
            return Err(Fault::Start);
        }
        Ok(supervisor)
    }

    pub(crate) fn pid(&self) -> u32 {
        self.child.id()
    }

    /// Bind the first model PID to a live, owned OS handle. Never accept a
    /// replacement in the same session, even if the PID is later recycled.
    pub(crate) fn owns_model(&self, pid: u32) -> bool {
        if self.requests.is_none() || pid == self.pid() {
            return false;
        }
        if let Some((bound, handle)) = self.model.get() {
            return *bound == pid && live(handle);
        }
        let Some(handle) = live_handle(pid) else {
            return false;
        };
        self.job.contains(handle.as_raw_handle()) && self.model.set((pid, handle)).is_ok()
    }

    pub(crate) fn model_image_matches(&self, expected: &Path) -> bool {
        let Some((_, handle)) = self.model.get() else {
            return false;
        };
        let mut image = vec![0u16; 32_768];
        let mut len = image.len() as u32;
        // SAFETY: held process handle with query access, capacity in UTF-16 units.
        let ok = unsafe {
            QueryFullProcessImageNameW(
                handle.as_raw_handle(),
                PROCESS_NAME_WIN32,
                image.as_mut_ptr(),
                &mut len,
            )
        };
        if ok == 0 {
            return false;
        }
        let actual = PathBuf::from(OsString::from_wide(&image[..len as usize]));
        matches!((expected.canonicalize(), actual.canonicalize()),
            (Ok(a), Ok(b)) if a == b && live(handle))
    }

    fn receive(&self, deadline: Instant, mut guard: impl FnMut() -> bool) -> Result<Event, Fault> {
        loop {
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Fault::Timeout);
            }
            let result = self.replies.recv_timeout(left.min(POLL));
            if !guard() {
                return Err(Fault::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(Fault::Timeout);
            }
            match result {
                Ok(reply) => return reply,
                Err(RecvTimeoutError::Disconnected) => return Err(Fault::Crash),
                Err(RecvTimeoutError::Timeout) => {}
            }
        }
    }

    pub(crate) fn rpc(
        &mut self,
        request: &[u8],
        deadline: Instant,
        guard: impl FnMut() -> bool,
    ) -> Result<Vec<u8>, Fault> {
        self.dispatch(request, deadline, guard, false)
    }

    /// v1 uses Python print() on Windows, which writes CRLF.
    pub(crate) fn rpc_legacy(
        &mut self,
        request: &[u8],
        deadline: Instant,
    ) -> Result<Vec<u8>, Fault> {
        self.dispatch(request, deadline, || true, true)
    }

    fn dispatch(
        &mut self,
        request: &[u8],
        deadline: Instant,
        mut guard: impl FnMut() -> bool,
        accept_crlf: bool,
    ) -> Result<Vec<u8>, Fault> {
        let result = (|| {
            let sender = self.requests.as_ref().ok_or(Fault::Crash)?;
            if request.is_empty()
                || request.len() > 4095
                || request.contains(&b'\n')
                || request.contains(&b'\r')
            {
                return Err(Fault::Frame);
            }
            if !guard() {
                return Err(Fault::Cancelled);
            }
            if Instant::now() >= deadline {
                return Err(Fault::Timeout);
            }
            sender.try_send(request.to_vec()).map_err(|_| Fault::Io)?;
            let Event::Reply(mut bytes) = self.receive(deadline, guard)? else {
                return Err(Fault::Crash);
            };
            if accept_crlf && bytes.last() == Some(&b'\r') {
                bytes.pop();
            }
            if bytes.is_empty() || bytes.contains(&b'\r') {
                return Err(Fault::Frame);
            }
            Ok(bytes)
        })();
        if result.is_err() {
            self.requests.take();
            self.job.terminate();
        }
        result
    }

    fn wait_empty(&mut self, deadline: Instant) -> Result<ExitStatus, Fault> {
        loop {
            if let Some(status) = self.child.try_wait().map_err(|_| Fault::Io)?
                && self.job.empty()?
            {
                return Ok(status);
            }
            let left = deadline.saturating_duration_since(Instant::now());
            if left.is_zero() {
                return Err(Fault::Timeout);
            }
            thread::sleep(left.min(Duration::from_millis(10)));
        }
    }

    /// After the typed stop reply, require a clean EOF, adapter exit code and
    /// an empty job before the broker can accept any result from this session.
    pub(crate) fn shutdown(mut self, deadline: Instant) -> Result<(), Fault> {
        let result = (|| {
            self.requests.take().ok_or(Fault::Crash)?;
            if !matches!(self.receive(deadline, || true)?, Event::Eof) {
                return Err(Fault::Frame);
            }
            if !self.wait_empty(deadline)?.success() {
                return Err(Fault::Crash);
            }
            Ok(())
        })();
        if result.is_err() {
            self.abort()?;
            return result;
        }
        self.slot.take().ok_or(Fault::Quarantined)?.release()
    }

    pub(crate) fn abort(mut self) -> Result<(), Fault> {
        self.force_close()
    }

    fn force_close(&mut self) -> Result<(), Fault> {
        let Some(slot) = self.slot.take() else {
            return Ok(());
        };
        self.requests.take();
        self.job.terminate();
        // Assignment may itself have failed. Child::kill uses our original
        // process handle, including for an unassigned suspended adapter.
        let _ = self.child.kill();
        self.wait_empty(Instant::now() + KILL_WAIT)
            .map_err(|_| Fault::Quarantined)?;
        slot.release()
    }
}

impl Drop for Supervisor {
    fn drop(&mut self) {
        // Backstop for early returns. Failed verification leaves the marker.
        let _ = self.force_close();
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::fs;
    use tempfile::tempdir;

    const FAKE: &str = r#"
import os, subprocess, sys, time
def reply(data):
    sys.stdout.buffer.write(data + b'\n')
    sys.stdout.buffer.flush()
for request in sys.stdin.buffer:
    op = request.rstrip(b'\n')
    if op == b'load':
        model = subprocess.Popen([sys.executable, '-I', '-S', '-c', 'import time;time.sleep(12)'],
            stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)
        reply(str(model.pid).encode())
    elif op == b'path':
        reply(sys.executable.encode())
    elif op == b'legacy':
        reply(b'{"ok":true}\r')
    elif op == b'unload':
        model.terminate()
        model.wait(1)
        reply(b'ok')
    elif op == b'crash':
        os._exit(7)
    elif op == b'hang':
        time.sleep(12)
    elif op == b'no-read':
        for _ in range(16):
            reply(b'ok')
            time.sleep(.08)
        time.sleep(12)
    elif op == b'oversize':
        reply(b'x' * 65536)
    elif op == b'truncated':
        sys.stdout.buffer.write(b'not-finished')
        break
    elif op == b'stop-dirty':
        reply(b'ok')
        time.sleep(.08)
        sys.stdout.buffer.write(b'x')
        break
    elif op == b'stop-hang':
        reply(b'ok')
        time.sleep(12)
    elif op == b'stop':
        reply(b'ok')
        break
    else:
        reply(op)
"#;

    fn python(source: &str) -> Command {
        let mut cmd = Command::new("python.exe");
        cmd.args(["-I", "-S", "-B", "-u", "-c", source]);
        cmd
    }

    fn deadline() -> Instant {
        Instant::now() + Duration::from_secs(4)
    }

    fn start(path: &Path) -> Supervisor {
        Supervisor::start_at(path.to_owned(), python(FAKE), deadline()).unwrap()
    }

    fn model(s: &mut Supervisor) -> u32 {
        let bytes = s.rpc(b"load", deadline(), || true).unwrap();
        let pid = std::str::from_utf8(&bytes).unwrap().parse().unwrap();
        assert!(s.owns_model(pid));
        assert!(!s.owns_model(s.pid()));
        assert!(!s.owns_model(std::process::id()));
        pid
    }

    fn released(path: &Path) {
        HostLock::acquire_at(path).unwrap().release().unwrap();
        assert_eq!(fs::metadata(path).unwrap().len(), 0);
    }

    #[test]
    fn bound_model_image_and_exit_are_checked_against_held_handle() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let mut s = start(&path);
        let pid = model(&mut s);
        let executable = String::from_utf8(s.rpc(b"path", deadline(), || true).unwrap()).unwrap();
        assert!(!s.model_image_matches(&std::env::current_exe().unwrap()));
        assert!(s.model_image_matches(Path::new(&executable)));
        s.rpc(b"unload", deadline(), || true).unwrap();
        assert!(!s.owns_model(pid));
        assert!(!s.model_image_matches(Path::new(&executable)));
        s.abort().unwrap();
        released(&path);
    }

    #[test]
    fn only_legacy_accepts_a_crlf_terminator() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let mut s = start(&path);
        let bytes = s.rpc_legacy(b"legacy", deadline()).unwrap();
        assert_eq!(bytes.last(), Some(&b'}'));
        assert_eq!(
            serde_json::from_slice::<serde_json::Value>(&bytes).unwrap()["ok"],
            true
        );
        assert_eq!(s.rpc(b"legacy", deadline(), || true), Err(Fault::Frame));
        s.abort().unwrap();
        released(&path);
    }

    #[test]
    fn exclusive_until_verified_and_dirty_drop_blocks_restart() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let mut s = start(&path);
        assert!(matches!(HostLock::acquire_at(&path), Err(Fault::Busy)));
        assert_eq!(s.rpc(b"hello", deadline(), || true).unwrap(), b"hello");
        assert_eq!(s.rpc(b"stop", deadline(), || true).unwrap(), b"ok");
        assert!(matches!(HostLock::acquire_at(&path), Err(Fault::Busy)));
        s.shutdown(deadline()).unwrap();
        released(&path);
        drop(HostLock::acquire_at(&path).unwrap());
        assert!(matches!(
            HostLock::acquire_at(&path),
            Err(Fault::Quarantined)
        ));
    }

    #[test]
    fn host_crash_closes_job_and_quarantines_even_after_restart() {
        const SUBPROCESS: &str = "VISION_SUPERVISOR_CRASH_TEST_CHILD";
        if std::env::var_os(SUBPROCESS).is_some() {
            let mut s = start(Path::new("slot.lock"));
            let pid = model(&mut s);
            fs::write("pids.tmp", format!("{} {pid}", s.pid())).unwrap();
            fs::rename("pids.tmp", "ready").unwrap();
            thread::sleep(Duration::from_secs(8));
            panic!("expected test parent to terminate this process");
        }
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let ready = temp.path().join("ready");
        let mut host = Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "review_supervisor::tests::host_crash_closes_job_and_quarantines_even_after_restart"])
            .current_dir(temp.path())
            .env(SUBPROCESS, "1")
            .creation_flags(CREATE_NO_WINDOW)
            .spawn().unwrap();
        let end = deadline();
        while !ready.exists() && Instant::now() < end {
            thread::sleep(Duration::from_millis(10));
        }
        let locked = matches!(HostLock::acquire_at(&path), Err(Fault::Busy));
        host.kill().unwrap(); // bypass Drop in the child test executable
        assert!(locked);
        let pids: Vec<u32> = fs::read_to_string(ready)
            .unwrap()
            .split_whitespace()
            .map(|s| s.parse().unwrap())
            .collect();
        let end = deadline();
        while host.try_wait().unwrap().is_none()
            || pids.iter().any(|&pid| live_handle(pid).is_some())
        {
            assert!(Instant::now() < end, "job leaked after host exit");
            thread::sleep(Duration::from_millis(10));
        }
        assert!(matches!(
            HostLock::acquire_at(&path),
            Err(Fault::Quarantined)
        ));
    }

    #[test]
    fn startup_deadline_missing_executable_and_crashes_leave_no_slot() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        assert!(matches!(
            Supervisor::start_at(path.clone(), python(FAKE), Instant::now()),
            Err(Fault::Timeout)
        ));
        let missing = Command::new(temp.path().join("missing.exe"));
        assert!(matches!(
            Supervisor::start_at(path.clone(), missing, deadline()),
            Err(Fault::Start)
        ));
        for (src, load) in [
            ("import os;os._exit(3)", false),
            (FAKE, false),
            (FAKE, true),
        ] {
            let mut s = Supervisor::start_at(path.clone(), python(src), deadline()).unwrap();
            if load {
                model(&mut s);
            }
            assert!(matches!(
                s.rpc(b"crash", deadline(), || true),
                Err(Fault::Crash | Fault::Io)
            ));
            s.abort().unwrap();
            released(&path);
        }
    }

    #[test]
    fn hang_or_guard_loss_kills_only_owned_tree_and_fences_late_reply() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        for cancel in [true, false] {
            let mut s = start(&path);
            let pid = model(&mut s);
            let started = Instant::now();
            let error = s.rpc(b"hang", started + Duration::from_millis(350), || {
                !cancel || started.elapsed() < Duration::from_millis(100)
            });
            assert_eq!(
                error,
                Err(if cancel {
                    Fault::Cancelled
                } else {
                    Fault::Timeout
                })
            );
            assert!(s.rpc(b"late", deadline(), || true).is_err());
            s.abort().unwrap();
            assert!(started.elapsed() < Duration::from_secs(3));
            assert!(live_handle(pid).is_none());
            released(&path);
        }
    }

    #[test]
    fn invalid_frame_boundaries_and_trailing_stdout_rejected() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        for bytes in [
            b"oversize".as_slice(),
            b"truncated",
            b"line\ninjection",
            &[b'x'; 4096],
        ] {
            let mut s = start(&path);
            assert_eq!(s.rpc(bytes, deadline(), || true), Err(Fault::Frame));
            s.abort().unwrap();
            released(&path);
        }
        let mut s = start(&path);
        assert_eq!(s.rpc(b"stop-dirty", deadline(), || true).unwrap(), b"ok");
        assert_eq!(s.shutdown(deadline()), Err(Fault::Frame));
        released(&path);
    }

    #[test]
    fn shutdown_deadline_terminates_uncooperative_adapter() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let mut s = start(&path);
        let pid = model(&mut s);
        s.rpc(b"stop-hang", deadline(), || true).unwrap();
        let started = Instant::now();
        assert_eq!(
            s.shutdown(started + Duration::from_millis(100)),
            Err(Fault::Timeout)
        );
        assert!(started.elapsed() < Duration::from_secs(3));
        assert!(live_handle(pid).is_none());
        released(&path);
    }

    #[test]
    fn writer_backpressure_has_the_same_deadline_as_read() {
        let temp = tempdir().unwrap();
        let path = temp.path().join("slot.lock");
        let mut s = start(&path);
        s.rpc(b"no-read", deadline(), || true).unwrap();
        let end = Instant::now() + Duration::from_millis(650);
        let err = loop {
            if let Err(err) = s.rpc(&[b'x'; 4095], end, || true) {
                break err;
            }
        };
        assert_eq!(err, Fault::Timeout);
        s.abort().unwrap();
        released(&path);
    }
}
