//! Review RPC v2, private UTF-8 JSON lines. No authority or database fields in the DTO.
//! Framing is performed by the supervisor. Both caps include the terminating LF.
use crate::valid_id;
use serde::{Deserialize, Serialize};

pub(crate) const PROMPT: &str = "link-v2";

#[derive(Deserialize, Serialize, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Op {
    Preflight,
    Load,
    Warm,
    InferReviewV2,
    Stop,
}

#[derive(Deserialize, Serialize, PartialEq, Eq)]
#[serde(deny_unknown_fields)]
pub(crate) struct Header {
    pub v: u8,
    pub op: Op,
    pub session_epoch: String,
    pub request_id: String,
    pub stage: String,
    pub review_id: i64,
    pub generation: i64,
    pub fence: i64,
    pub snapshot_hash: String,
    pub model: String,
    pub profile: String,
    pub prompt_version: String,
    pub budget_ms: u32,
    pub deadline_ms: i64,
    pub adapter_pid: u32,
}

#[derive(Serialize)]
pub(crate) struct Context<'a> {
    pub goal_id: &'a str,
    pub note: &'a str,
    pub candidates: &'a [String],
}

#[derive(Serialize)]
struct Request<'a> {
    header: &'a Header,
    context: Option<&'a Context<'a>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct Response {
    header: Header,
    body: Body,
}

#[derive(Deserialize, Debug, PartialEq, Eq, Clone, Copy)]
#[serde(rename_all = "snake_case")]
pub(crate) enum Fault {
    Resource,
    Timeout,
    ContextTooLarge,
    Runtime,
    InvalidReply,
}

#[derive(Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub(crate) enum Body {
    Resources {
        pid: u32,
        ram_free_mib: u32,
        vram_free_mib: u32,
        gpu_temp_c: u32,
    },
    Ready {
        pid: u32,
    },
    Proposal {
        pid: u32,
        result: crate::verifier::ModelReply,
        prompt_tokens: u32,
        completion_tokens: u32,
    },
    Stopped {
        pid: u32,
        min_ram_mib: u32,
        min_vram_mib: u32,
        max_gpu_temp_c: u32,
    },
    Error {
        code: Fault,
    },
}

pub(crate) fn encode(header: &Header, context: Option<&Context<'_>>) -> Result<Vec<u8>, Fault> {
    if (header.op == Op::InferReviewV2) != context.is_some() || header.budget_ms == 0 {
        return Err(Fault::Runtime);
    }
    if let Some(c) = context {
        if valid_id(c.goal_id).is_err()
            || c.note.trim().is_empty()
            || c.note.len() > 600
            || !(1..=8).contains(&c.candidates.len())
            || c.candidates
                .iter()
                .any(|id| id.len() > 64 || valid_id(id).is_err())
            || c.candidates.windows(2).any(|w| w[0] >= w[1])
        {
            return Err(Fault::ContextTooLarge);
        }
    }
    let frame = serde_json::to_vec(&Request { header, context }).map_err(|_| Fault::Runtime)?;
    if frame.len() > 4095 {
        return Err(Fault::ContextTooLarge);
    }
    Ok(frame)
}

pub(crate) fn decode(
    frame: &[u8],
    expected: &Header,
    model_pid: u32,
    now_ms: i64,
) -> Result<Body, Fault> {
    if now_ms >= expected.deadline_ms {
        return Err(Fault::Timeout);
    }
    if frame.len() > 65535 || frame.contains(&b'\n') || frame.contains(&b'\r') {
        return Err(Fault::InvalidReply);
    }
    // Serde accepts positional arrays for structs. Require JSON objects as well,
    // then deserialize the original bytes, preserving duplicate-field detection.
    let shape: serde_json::Value =
        serde_json::from_slice(frame).map_err(|_| Fault::InvalidReply)?;
    if !shape["header"].is_object()
        || !shape["body"].is_object()
        || shape["body"].get("result").is_some_and(|v| !v.is_object())
    {
        return Err(Fault::InvalidReply);
    }
    let reply: Response = serde_json::from_slice(frame).map_err(|_| Fault::InvalidReply)?;
    if &reply.header != expected {
        return Err(Fault::InvalidReply);
    }
    let valid = match (&reply.body, expected.op) {
        (Body::Error { code }, _) => return Err(*code),
        (Body::Resources { pid: 0, .. }, Op::Preflight) => model_pid == 0,
        (Body::Ready { pid }, Op::Load) => {
            model_pid == 0 && *pid != 0 && *pid != expected.adapter_pid
        }
        (Body::Resources { pid, .. }, Op::Warm) | (Body::Stopped { pid, .. }, Op::Stop) => {
            model_pid != 0 && *pid == model_pid
        }
        (
            Body::Proposal {
                pid,
                prompt_tokens,
                completion_tokens,
                ..
            },
            Op::InferReviewV2,
        ) => {
            model_pid != 0
                && *pid == model_pid
                && (1..=896).contains(prompt_tokens)
                && (1..=128).contains(completion_tokens)
        }
        _ => false,
    };
    if !valid {
        return Err(Fault::InvalidReply);
    }
    Ok(reply.body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn sample() -> Header {
        Header {
            v: 2,
            op: Op::InferReviewV2,
            session_epoch: "b".repeat(32),
            request_id: "review-7-fast-2".into(),
            stage: "fast".into(),
            review_id: 7,
            generation: 1,
            fence: 2,
            snapshot_hash: "c".repeat(64),
            model: "4B".into(),
            profile: "Q4_K_M".into(),
            prompt_version: "link-v2".into(),
            budget_ms: 1500,
            deadline_ms: 9000,
            adapter_pid: 217,
        }
    }
    fn proposal() -> serde_json::Value {
        json!({"header":sample(),"body":{"kind":"proposal","pid":333,
             "result":{"selected":["A"],"evidence_ids":["g1","b1"],"reason_code":"note_match"},
             "prompt_tokens":200,"completion_tokens":24}})
    }
    fn parse(frame: &[u8]) -> Result<Body, Fault> {
        decode(frame, &sample(), 333, 8999)
    }

    #[test]
    fn binds_every_field_pid_and_expiry() {
        let reply = proposal();
        let valid = serde_json::to_vec(&reply).unwrap();
        assert!(matches!(parse(&valid), Ok(Body::Proposal { .. })));
        for (key, original) in reply["header"].as_object().unwrap() {
            let mut change = reply.clone();
            change["header"][key] = if let Some(n) = original.as_i64() {
                json!(n + 1)
            } else {
                json!("wrong")
            };
            assert!(
                parse(&serde_json::to_vec(&change).unwrap()).is_err(),
                "{key}"
            );
        }
        assert!(decode(&valid, &sample(), 334, 8999).is_err());
        assert!(matches!(
            decode(&valid, &sample(), 333, 9000),
            Err(Fault::Timeout)
        ));
    }

    #[test]
    fn rejects_duplicate_keys_extra_output_arrays_oversize_and_unknown_fields() {
        let ok = proposal().to_string();
        for bad in [
            ok.replace("\"pid\":333", "\"pid\":333,\"pid\":333"),
            ok.replace("\"v\":2", "\"v\":2,\"v\":2"),
            ok.replace("\"selected\":", "\"selected\":[],\"selected\":"),
            ok.replace("\"selected\":", "\"action\":true,\"selected\":"),
            ok.replace("\"kind\":", "\"debug\":true,\"kind\":"),
            ok.replace("\"kind\":", "\"kind\":\"proposal\",\"kind\":"),
            format!("{ok}\n{{}}"),
            format!("{ok}\n"),
            format!("{ok}{}", " ".repeat(65536)),
            "{".to_string(),
        ] {
            assert!(parse(bad.as_bytes()).is_err());
        }
        let mut frame = proposal();
        frame["body"]["result"] = json!([["A"], ["g1", "b1"], "note_match"]);
        assert!(parse(frame.to_string().as_bytes()).is_err());
        for (k, v) in [
            ("prompt_tokens", json!(1010)),
            ("completion_tokens", json!(0)),
            ("pid", json!(null)),
            ("kind", json!("stopped")),
        ] {
            let mut frame = proposal();
            frame["body"][k] = v;
            assert!(parse(frame.to_string().as_bytes()).is_err());
        }
    }

    #[test]
    fn sends_only_bounded_context_for_inference() {
        let mut header = sample();
        let mut dto = Context {
            goal_id: "G",
            note: "private installer",
            candidates: &["installer".to_owned()],
        };
        assert!(encode(&header, None).is_err());
        let frame = encode(&header, Some(&dto)).unwrap();
        let v: serde_json::Value = serde_json::from_slice(&frame).unwrap();
        assert_eq!(v["context"].as_object().unwrap().len(), 3);
        let escaped = "\0".repeat(600);
        let long_id = "g".repeat(128);
        dto.goal_id = &long_id;
        dto.note = &escaped;
        assert!(matches!(
            encode(&header, Some(&dto)),
            Err(Fault::ContextTooLarge)
        ));
        header.op = Op::Load;
        assert!(encode(&header, Some(&dto)).is_err());
        let frame = encode(&header, None).unwrap();
        assert!(!String::from_utf8(frame).unwrap().contains("private"));
    }
}
