//! Private stdio worker runtime; reuses Python guard and one owned llama-server.
use crate::model_broker::{Model, Resources};
use crate::worker_runner::{InferenceInput, RuntimeReply, WorkerRuntime};
use serde_json::{Value, json};
use std::{
    io::{BufRead, BufReader, Read, Write},
    path::PathBuf,
    process::{Child, ChildStdin, ChildStdout, Command, Stdio},
};
pub struct StdioWorkerRuntime {
    child: Child,
    stdin: Option<ChildStdin>,
    stdout: BufReader<ChildStdout>,
    pub calls: Vec<(Model, f64)>,
}
fn label(m: Model) -> &'static str {
    match m {
        Model::Fast4B => "4B",
        Model::Review8B => "8B",
    }
}
impl StdioWorkerRuntime {
    pub fn start() -> Result<Self, String> {
        let script =
            PathBuf::from(env!("CARGO_MANIFEST_DIR")).join("../core/worker_runtime_adapter.py");
        let mut cmd = Command::new("py");
        cmd.args(["-3", "-u"])
            .arg(script)
            .env("PYTHONUTF8", "1")
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::inherit());
        #[cfg(windows)]
        {
            use std::os::windows::process::CommandExt;
            cmd.creation_flags(0x08000000);
        }
        let mut child = cmd.spawn().map_err(|e| e.to_string())?;
        let stdin = child.stdin.take().ok_or("adapter stdin unavailable")?;
        let stdout = child.stdout.take().ok_or("adapter stdout unavailable")?;
        Ok(Self {
            child,
            stdin: Some(stdin),
            stdout: BufReader::new(stdout),
            calls: vec![],
        })
    }
    fn rpc(&mut self, request: Value) -> Result<Value, String> {
        let mut bytes = serde_json::to_vec(&request).map_err(|e| e.to_string())?;
        bytes.push(b'\n');
        if bytes.len() > 4096 {
            return Err("request exceeds transport bound".into());
        }
        let w = self.stdin.as_mut().ok_or("adapter closed")?;
        w.write_all(&bytes)
            .and_then(|_| w.flush())
            .map_err(|e| e.to_string())?;
        let mut line = Vec::new();
        Read::by_ref(&mut self.stdout)
            .take(65537)
            .read_until(b'\n', &mut line)
            .map_err(|e| e.to_string())?;
        if line.len() > 65536 || line.last() != Some(&b'\n') {
            return Err("invalid adapter response frame".into());
        }
        let v: Value = serde_json::from_slice(&line).map_err(|e| e.to_string())?;
        if v["ok"].as_bool() != Some(true) {
            return Err(v["error"].as_str().unwrap_or("adapter error").to_owned());
        }
        Ok(v)
    }
}
impl WorkerRuntime for StdioWorkerRuntime {
    fn resources(&mut self) -> Result<Resources, String> {
        let v = self.rpc(json!({"op":"resources"}))?;
        let r = &v["resources"];
        let n = |k: &str| {
            r[k].as_u64()
                .and_then(|x| u32::try_from(x).ok())
                .ok_or_else(|| format!("bad resource {k}"))
        };
        Ok(Resources {
            ram_free_mib: n("ram_free_mib")?,
            vram_free_mib: n("vram_free_mib")?,
            gpu_temp_c: n("gpu_temp_c")?,
            interactive_waiting: r["interactive_waiting"]
                .as_bool()
                .ok_or("bad interactive flag")?,
        })
    }
    fn load(&mut self, m: Model) -> Result<u64, String> {
        let v = self.rpc(json!({"op":"load","model":label(m)}))?;
        if v["model"].as_str() != Some(label(m)) || v["ready"].as_bool() != Some(true) {
            return Err("ready proof missing".into());
        }
        v["pid"].as_u64().ok_or("PID missing".into())
    }
    fn infer(&mut self, m: Model, input: &InferenceInput) -> Result<RuntimeReply, String> {
        let v = self.rpc(json!({"op":"infer_context","context":input}))?;
        if v["model"].as_str() != Some(label(m)) {
            return Err("wrong model".into());
        }
        let selected = match &v["selected"] {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            _ => return Err("bad selection".into()),
        };
        let pid = v["pid"].as_u64().ok_or("PID missing")?;
        self.calls.push((m, v["elapsed_s"].as_f64().unwrap_or(0.0)));
        Ok(RuntimeReply {
            model: m,
            pid,
            selected,
        })
    }
    fn stop(&mut self) -> Result<Option<u64>, String> {
        let v = self.rpc(json!({"op":"stop"}))?;
        if v["verified_exit"].as_bool() != Some(true) {
            return Err("exit unverified".into());
        }
        match &v["pid"] {
            Value::Null => Ok(None),
            Value::Number(n) => n.as_u64().map(Some).ok_or("bad PID".into()),
            _ => Err("bad PID".into()),
        }
    }
}
impl Drop for StdioWorkerRuntime {
    fn drop(&mut self) {
        self.stdin.take();
        let _ = self.child.wait();
    }
}
