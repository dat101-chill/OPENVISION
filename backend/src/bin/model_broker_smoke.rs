//! Controlled live switch smoke, using only fixed synthetic prompt adapter.
use serde_json::{Value, json};
use std::{
    fs,
    io::{BufRead, BufReader, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
    time::Instant,
};
use vision_backend::model_broker::*;
type Res<T> = Result<T, String>;

struct Adapter {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
}
impl Adapter {
    fn start() -> Res<Self> {
        let path =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../core/model_runtime_adapter.py");
        let mut command = Command::new("py");
        command
            .arg("-3")
            .arg("-u")
            .arg(path)
            .env("PYTHONUTF8", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            command.creation_flags(0x08000000);
        }
        let mut child = command.spawn().map_err(|e| e.to_string())?;
        let stdin = child.stdin.take().ok_or("missing stdin")?;
        let stdout = BufReader::new(child.stdout.take().ok_or("missing stdout")?);
        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout,
        })
    }
    fn rpc(&mut self, request: Value) -> Res<Value> {
        let writer = self.stdin.as_mut().ok_or("adapter closed")?;
        serde_json::to_writer(&mut *writer, &request).map_err(|e| e.to_string())?;
        writer
            .write_all(b"\n")
            .and_then(|_| writer.flush())
            .map_err(|e| e.to_string())?;
        let mut line = String::new();
        if self
            .stdout
            .read_line(&mut line)
            .map_err(|e| e.to_string())?
            == 0
        {
            return Err("adapter exited".into());
        }
        if line.len() > 65536 {
            return Err("oversized adapter response".into());
        }
        let result: Value = serde_json::from_str(&line).map_err(|e| e.to_string())?;
        if result.get("ok").and_then(Value::as_bool) != Some(true) {
            return Err(result
                .get("error")
                .and_then(Value::as_str)
                .unwrap_or("adapter failed")
                .to_owned());
        }
        Ok(result)
    }
    fn resources(&mut self) -> Res<Resources> {
        let x = self.rpc(json!({"op":"resources"}))?;
        let r = &x["resources"];
        let number = |name: &str| -> Res<u32> {
            u32::try_from(
                r[name]
                    .as_u64()
                    .ok_or_else(|| format!("missing resource {name}"))?,
            )
            .map_err(|e| e.to_string())
        };
        Ok(Resources {
            ram_free_mib: number("ram_free_mib")?,
            vram_free_mib: number("vram_free_mib")?,
            gpu_temp_c: number("gpu_temp_c")?,
            interactive_waiting: false,
        })
    }
}
impl Drop for Adapter {
    fn drop(&mut self) {
        // EOF causes the adapter to stop only its owned process in finally.
        self.stdin.take();
        let _ = self.child.wait();
    }
}
fn label(m: Model) -> &'static str {
    match m {
        Model::Fast4B => "4B",
        Model::Review8B => "8B",
    }
}
struct Smoke {
    adapter: Adapter,
    broker: Broker,
    pid: Option<u64>,
    trace: Vec<Value>,
}
impl Smoke {
    fn start() -> Res<Self> {
        Ok(Self {
            adapter: Adapter::start()?,
            broker: Broker::default(),
            pid: None,
            trace: vec![],
        })
    }
    fn note(&mut self, kind: &str, v: Value) {
        self.trace.push(json!({"event":kind,"detail":v}));
        println!("{} {}", kind, self.trace.last().unwrap()["detail"]);
    }
    fn stop_owned(&mut self) -> Res<()> {
        let token = self
            .broker
            .begin_unload()
            .map_err(|_| "slot cannot unload")?;
        let result = self.adapter.rpc(json!({"op":"stop"}))?;
        if result["verified_exit"].as_bool() != Some(true) || result["pid"].as_u64() != self.pid {
            return Err("adapter did not confirm owned PID exit".into());
        }
        self.broker.stopped(token).map_err(|_| "stale stop")?;
        self.pid = None;
        self.note("verified_exit", result);
        Ok(())
    }
    fn ready(&mut self, r: RouteRequest, expected: Model) -> Res<()> {
        // At most one unload and one load; route recomputed from live resources.
        for _ in 0..3 {
            let res = self.adapter.resources()?;
            let route = decide(r, self.broker.slot(), res);
            self.note("route",json!({"route":format!("{route:?}"),"slot":format!("{:?}",self.broker.slot()),"ram_free_mib":res.ram_free_mib,"vram_free_mib":res.vram_free_mib}));
            match route {
                Route::Run(model) if model == expected => return Ok(()),
                Route::UnloadThenRecheck(_) => self.stop_owned()?,
                Route::Load(model) if model == expected => {
                    let token = self.broker.begin_load(model).map_err(|_| "slot occupied")?;
                    let result = self
                        .adapter
                        .rpc(json!({"op":"load","model":label(model)}))?;
                    let pid = result["pid"].as_u64().ok_or("missing PID")?;
                    if result["ready"].as_bool() != Some(true)
                        || result["model"].as_str() != Some(label(model))
                        || self.pid.is_some()
                    {
                        return Err("load ownership not verified".into());
                    }
                    self.broker.loaded(token).map_err(|_| "stale ready")?;
                    self.pid = Some(pid);
                    self.note("model_ready", result);
                }
                other => return Err(format!("switch stopped safely: {other:?}")),
            }
        }
        Err("route iteration budget exceeded".into())
    }
    fn invoke(&mut self, req: RouteRequest, model: Model, task: Value) -> Res<Value> {
        self.ready(req, model)?;
        let token = self
            .broker
            .begin_run(model)
            .map_err(|_| "cannot claim inference")?;
        let output = self.adapter.rpc(task)?;
        if output["model"].as_str() != Some(label(model)) || output["pid"].as_u64() != self.pid {
            return Err("completion from wrong process".into());
        }
        self.broker
            .finished(token)
            .map_err(|_| "stale completion")?;
        self.note("inference", output.clone());
        Ok(output)
    }
    fn run(&mut self) -> Res<()> {
        let first = RouteRequest {
            semantics: true,
            facts: FactState::Fresh,
            stage: Stage::Initial,
            priority: Priority::Interactive,
            allow_review: true,
            remaining_ms: 30_000,
        };
        let fast = self.invoke(
            first,
            Model::Fast4B,
            json!({"op":"infer","task":"semantic"}),
        )?;
        let draft = fast["answer"]["selected"]
            .as_array()
            .ok_or("bad fast proposal")?
            .clone();
        self.note("fixture_stage",json!({"status":"unresolved","note":"Synthetic diagnostic explicitly requests second opinion; no actual action."}));
        let start = Instant::now();
        let second = RouteRequest {
            priority: Priority::Background,
            stage: Stage::FastUnresolved,
            remaining_ms: 30_000,
            ..first
        };
        let reviewed = self.invoke(
            second,
            Model::Review8B,
            json!({"op":"infer","task":"review","draft":draft}),
        )?;
        let same = fast["answer"]["selected"] == reviewed["answer"]["selected"];
        self.note("reconcile",json!({"resolution":format!("{:?}",reconcile(Proof::Unknown,Proof::Unknown,same)),"same_proposal":same,"note":"no independent proof; no action is executed"}));
        // A real new interactive chat takes back the fast slot after review.
        let chat = self.invoke(first, Model::Fast4B, json!({"op":"infer","task":"chat"}))?;
        self.note("round_trip",json!({"seconds":start.elapsed().as_secs_f64(),"restored_fast":chat["model"]=="4B","note":"4B unload, 8B load+review, 8B unload, 4B load+chat"}));
        self.stop_owned()
    }
}
fn main() {
    let out = PathBuf::from(env!("CARGO_MANIFEST_DIR"))
        .join("../benchmarks/2026-12-28/dual-reasoning/live-broker-result.json");
    let mut smoke = match Smoke::start() {
        Ok(s) => s,
        Err(e) => {
            eprintln!("adapter startup: {e}");
            std::process::exit(1)
        }
    };
    let result = smoke.run();
    let report = json!({"status":if result.is_ok(){"complete"}else{"blocked_or_failed"},"error":result.as_ref().err(),"trace":smoke.trace});
    // Drop waits for EOF/finally cleanup even when a route fails.
    drop(smoke);
    if let Err(e) = fs::write(&out, serde_json::to_vec_pretty(&report).unwrap()) {
        eprintln!("report write failed: {e}");
        std::process::exit(1)
    }
    if let Err(e) = result {
        eprintln!("{e}");
        std::process::exit(1)
    }
}
