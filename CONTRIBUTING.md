# Contributing to Hey Dani Agent Studio

Thank you for your interest in improving **Hey Dani Agent Studio**!

## Development Setup

```bash
pip install -r requirements.txt
python -m unittest discover -s tests -v
python -m agent_studio --port 7860
```

## Contribution Rules

1. **Strict Zero-PII Policy:** Never commit personal file paths (`C:\Users\<name>`, `/Users/<name>`, `/home/<name>`), API keys, access tokens, private emails, or private workflow files.
2. **Keep Core Engine Self-Contained:** Changes under `heydani_core/` must remain multi-OS (`Windows`, `macOS`, `Linux`), thread-safe (`threading.RLock`), and free of closed-source product dependencies. Use `heydani_core.hooks` for optional integrations.
3. **Add Tests:** Every bug fix or feature must include unit tests under `tests/` runnable offline via `python -m unittest discover -s tests`.
4. **License Agreement:** By submitting a pull request, you agree that your contribution is licensed under the repository's [Apache License 2.0](./LICENSE).
