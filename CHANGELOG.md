# Changelog

## 0.2.0 — 2026-12-09

- Expressive voices: `hx_…` (Hinglish v5 Expressive) and `x_…` (English (US) Expressive). Mood, sound and pause tags in the LLM's reply are kept across sentences, and a tag cut off on its own is never sent (the API refuses a message of only tags). On these voices `expression` is a mood tag, never `style`.
- `VartaloopExpressionAdapter`: Pipecat's expressive conversation (`enable_expressive_conversation=True`) writes its universal tags as Vartaloop moods, sounds and pauses.
- On the other voices, expression tags are removed instead of being read aloud.
- New setting `roman_hindi` (`auto` / `off`).

## 0.1.1 — 2026-11-12

- First release on PyPI: `uv add pipecat-vartaloop`. Same code as 0.1.0; the sdist no longer carries the demo recording and the benchmark.

## 0.1.0 — 2026-11-07

- Published as the community package `pipecat-vartaloop`, imported as `pipecat_vartaloop`.
- `VartaloopTTSService` (WebSocket, one connection per session, one utterance per sentence, audio tagged with the turn's context) and `VartaloopHttpTTSService` (HTTP, chunked body forwarded as it arrives).
- Settings: `voice`, `expression`, `digits`, `speed`, `temperature`, `seed`, `postfx`, `profile`, `raw`; all runtime-updatable with `TTSUpdateSettingsFrame`.
