# Python core

The Python reference implements the original event-driven replay using the standard library and SQLite. Run these commands from the repository root:

```powershell
py -3 -B core/replay.py
py -3 -B -m unittest discover -s core -p 'test_*.py'
```

The default replay uses synthetic events and a mock linker. It checks that an authoritative failure close to a deadline creates one alert and that a newer passing build resolves it. For the durable HTTP service and workers, see the [Rust backend](../backend/README.md).

Optional experiments include a loopback-only LLM client, private adapters for the Rust model broker, and a Vietnamese voice HUD. Local inference and microphone use require a separately provisioned runtime and model files. Open the [static HUD](../demos/voice-demo/hud.html) to preview the interface.