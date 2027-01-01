# OPENVISION third-party references

OPENVISION is independently developed. The Rust backend and default replay run without the projects below.

- [OpenJarvis](https://github.com/open-jarvis/OpenJarvis) is an Apache-2.0 project consulted for local-first architecture. The optional Python adapter imports its OpenAI-compatible client when that dependency is installed.
- [OpenUltron](https://github.com/codeWithNitish01/OpenUltron) is an Apache-2.0 derivative of OpenJarvis with its own notices for bundled assets. It was consulted for desktop and voice design.
- [llama.cpp](https://github.com/ggml-org/llama.cpp) provides the optional local inference server. Model weights, including [Qwen3-VL-4B-Instruct](https://huggingface.co/Qwen/Qwen3-VL-4B-Instruct), are supplied separately.
- The experimental voice path can use [sherpa-onnx](https://github.com/k2-fsa/sherpa-onnx), [Vietnamese Zipformer](https://huggingface.co/hynt/Zipformer-30M-RNNT-6000h), and a [WeSpeaker speaker embedding model](https://wenet-e2e.github.io/wespeaker/pretrained.html). Each dependency and model is distributed under its own terms.

The repository contains OPENVISION source and synthetic fixtures. Third-party source checkouts, executables, model weights, and voice profiles are outside this distribution.