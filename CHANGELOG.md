# Changelog

## 0.3.0 — 2027-01-02

- **Speech-to-text:** `VartaloopSTTService`, for Hindi, Hinglish and English. Interim transcripts while the user speaks, a final one at every pause, and the transcript marked as final when the VAD reports the end of speech. Settings: `language`, `script`, `endpointing_ms`, `expect`, `verbatim`, all changeable mid-call. When the connection breaks, the audio that has no transcript yet is sent again.
- **Hinglish v6 voices** (`hx6_…`) are expressive voices: tags are kept, `style` is never sent, and a hesitation (`मुझे लगता है... कि`) is spoken in one piece.
- **Interruptions no longer wait for the network.** The bot fell silent only after the old connection was closed and the next one open, about four round trips. The next connection is now opened in the background.
- Speech with `interruptible = False` is spoken to its end when a reply after it is interrupted.
- `VartaloopExpressionAdapter` offers what each family of voices performs: 49 moods and 14 sounds on Hinglish, 82 moods and 12 sounds on English (US). It writes one mood at a time, and replaces the moods that do little on a Hinglish voice (`warm` becomes `friendly`, `calm` becomes `soothing`).
- Clients are shown the words without the tags: a spoken-text frame has them in `text`, and the reply as the LLM wrote it in `raw_text`, which goes into the context.
- **Calls at 8 or 16 kHz have a voice again with Pipecat 1.18 and later.** `VartaloopTTSService` used a converter that Pipecat has moved, and failed at every rate but 24 kHz. Pipecat converts the audio now.
- New setting `extra`: any other field of the API's request.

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
