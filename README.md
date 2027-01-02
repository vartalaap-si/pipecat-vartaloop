# pipecat-vartaloop

[Vartaloop](https://vartaloop.ai) speech-to-text and text-to-speech for
[Pipecat](https://github.com/pipecat-ai/pipecat): Hindi, Hinglish and English, streamed both ways. It is a
[Pipecat community integration](https://docs.pipecat.ai/api-reference/server/services/community-integrations), installed
as its own package and imported as `pipecat_vartaloop`.

Tested with Pipecat 1.18 and 1.19; 1.18 or later is required. Maintained by Vartaloop, the company behind the service.

```bash
uv add pipecat-vartaloop
export VARTALOOP_API_KEY=vt_live_…    # from https://tts.vartaloop.ai
export VARTALOOP_STT_API_KEY=…        # speech-to-text is in alpha and has keys of its own
```

```python
from pipecat_vartaloop import VartaloopSTTService, VartaloopTTSService

stt = VartaloopSTTService(settings=VartaloopSTTService.Settings(language="hi"))
tts = VartaloopTTSService(settings=VartaloopTTSService.Settings(voice="hx6_bela"))
pipeline = Pipeline([transport.input(), stt, user_aggregator, llm, tts, transport.output(), assistant_aggregator])
```

The [guide](https://docs.vartaloop.ai/guides/pipecat/) takes you from the keys to a bot on the phone, with recipes for phone
numbers, English and expressive conversation. `examples/voice-vartaloop.py` is the complete voice agent; `examples/voice-vartaloop-http.py`
is the variant with speech over HTTP. Run it from a clone and talk to it in the browser. Every transport the example offers needs its extra of Pipecat:

```bash
uv run --with "pipecat-ai[daily,livekit,runner,silero,webrtc,websocket]" python examples/voice-vartaloop.py --transport webrtc
```

Demo of the voice (36 s, live API): a greeting, a barge-in mid-answer, the new answer, and an expression change mid-call:
[docs/demo/vartaloop-pipecat-demo.mp4](docs/demo/vartaloop-pipecat-demo.mp4), recorded with
`examples/interruption_demo.py`.

## Services

| class | base | transport | use when |
|---|---|---|---|
| `VartaloopSTTService` | `WebsocketSTTService` | one `WS /v1/stt/stream` per session | the user speaks Hindi, English or a mix of both |
| `VartaloopTTSService` | `WebsocketTTSService` | one `WS /v1/tts/stream` per session | conversational agents: every sentence of a turn is its own utterance, sent as soon as it is complete, and an interruption stops the server |
| `VartaloopHttpTTSService` | `TTSService` | `POST /v1/tts`, chunked | pipelines without interruptions |

## Speech-to-text

Interim transcripts arrive while the user speaks (`InterimTranscriptionFrame`), and a final one at every pause
(`TranscriptionFrame`). Give the user aggregator a VAD, as in the example: when it reports the end of speech, the service
asks for whatever is still open, and the answer marks the transcript as final, so Pipecat's turn strategies have nothing
to wait for.

- **Audio** is sent frame by frame, as it comes from the transport, at the pipeline's own rate. Every common rate from 8
  to 48 kHz is taken as it is: phone audio needs no conversion.
- **A broken connection loses no words.** The service connects again and sends the audio that no final transcript has
  covered yet.
- **Word times and confidence** are in the frame's `result`, which is the server's own message.

`VartaloopSTTService.Settings` (an `STTSettings`); every field can be changed during a call with
`STTUpdateSettingsFrame`. `expect` applies at once, anything else with a new connection, at the end of the turn if the
user is speaking.

| field | default | notes |
|---|---|---|
| `language` | `hi` | `hi` is Hindi and Hinglish, English words included; `en` English; `auto` for callers who may speak either |
| `script` | `native` | how the text is written: `native` (Hindi in Devanagari, English in Latin letters), `roman` or `deva` |
| `endpointing_ms` | `160` | the pause after which the server ends an utterance by itself. With 160 the text is usually there before the VAD reports the end of speech. `0` leaves it to the VAD |
| `expect` | `free` | what you just asked the user for, which decides how numbers are written: `digits` (phone numbers, codes), `amount`, `date`, `time` |
| `verbatim` | `False` | keep numbers as words |

```python
# the agent has just asked for a phone number
await worker.queue_frame(STTUpdateSettingsFrame(delta=VartaloopSTTService.Settings(expect="digits")))
```

## Text-to-speech

Frames: `TTSStartedFrame` → `TTSAudioRawFrame` (16-bit PCM, 24 kHz, resampled to the pipeline rate when it differs) →
`TTSStoppedFrame`, with `TTSTextFrame` for the spoken text. TTFB metrics stop on the server's `first_audio_ms` event
(WebSocket) or the first body chunk (HTTP).

When the user interrupts, `VartaloopTTSService` drops its connection, which stops the server, and opens the next one in
the background: the bot falls silent without waiting for the network. Speech that must not be interrupted
(`TTSSpeakFrame` with `interruptible = False`) is spoken to its end.

`VartaloopTTSService.Settings` (a `TTSSettings`); every field can be changed during a call with `TTSUpdateSettingsFrame`
and applies from the next sentence, on the same connection.

| field | default | API field | notes |
|---|---|---|---|
| `voice` | `saanvi` | `voice` | any id from `GET /v1/voices`; the voice decides the language and the model. `hx6_…` and `x_…` are the expressive voices (see below) |
| `expression` (alias `style`) | `neutral` | `style` | `excited`, `sad`, `whisper` on the voices that carry them; on an expressive voice any mood |
| `digits` | `auto` | `digits` | how numbers are read: `hi`, `mixed`, `en`, `auto` |
| `speed` (alias `pace`) | voice's pace | `speed` | 0.5–2.0 |
| `temperature` | server's | `temperature` | 0–2 |
| `seed` | random | `seed` | |
| `postfx` | server's | `postfx` | |
| `profile` | `default` | `profile` | `telephony` |
| `roman_hindi` | server's `auto` | `roman_hindi` | `off` reads Latin words as written instead of as Roman Hindi |
| `raw` | `False` | `raw` | skip the normaliser |
| `extra` | `{}` | any | any other field of the API's request, such as `{"pitch": -1}` or `{"dictionary_id": "…"}` |
| `model` | `narad` | — | for metrics only; the server picks the model from the voice |
| `language` | `None` | — | not used: the voice decides |

### Expressive voices

Voices starting with `hx6_` (Hinglish v6, such as `hx6_bela` and `hx6_sahil`) and `x_` (English (US), such as `x_becca`
and `x_stanley`) take direction inside the text: a mood around words (`<cheerful> … </cheerful>`), a sound at a point
(`<laughs>`, `<sighs>`) or a pause (`<pause>`, `<longpause>`). The `hx_…` voices are Hinglish v5, which v6 replaces: every
`hx_<name>` is also there as `hx6_<name>`.

There are two ways to use them:

- **Vartaloop tags in the prompt.** Ask the LLM to write the tags. The service keeps a mood going when the reply is cut
  into sentences and never sends a tag on its own. Clients are shown the words without the tags; the context keeps
  them. `expression` becomes a mood around every sentence that has none.
- **Pipecat expressive conversation.** With `PipelineParams(enable_expressive_conversation=True)`, Pipecat's universal
  tags (`<<happy>>`, `[[laugh]]`, `[[pause 800]]`, `<<slow: 4 7 2>>`) are written in Vartaloop's markup by
  `VartaloopExpressionAdapter`.

The two families do not perform the same things: Hinglish has 49 moods and 14 sounds, English (US) 82 moods and 12
sounds. `warm`, `calm`, `reassuring`, `grateful`, `loving`, `polite`, `professional`, `apologetic` and `lowpitch` do
little on a Hinglish voice; write `friendly`, `soothing` or `empathetic` there. The adapter does that by itself. On the
other voices the tags are removed, so they are never read aloud. Every tag is in the
[Hinglish v6](https://docs.vartaloop.ai/guides/expressive-hinglish-v6/) and
[English (US)](https://docs.vartaloop.ai/guides/expressive-english/) guides.

**Hesitations.** A Hinglish v6 voice hesitates at three dots and goes on in the same breath:
`मुझे लगता है... कि parcel कल पहुँचेगा`. The service sends such a sentence in one piece. On the other voices three dots
end the sentence.

## Latency

**Speech-to-text.** The same live audio goes to a raw WebSocket and to the service at the same time, against a server on the
same machine, so that no network hides the difference. The service's final transcript comes 0.8 ms later in the median and
7.5 ms in the 90th percentile; a second raw connection against the first differs by 0.0 and 6.7 ms. Nothing is resampled or
collected on the way.

**Interruptions.** The bot falls silent after 3 ms. With 0.2.0 it took the network's time as well: 172 ms at 40 ms round trip.

**Text-to-speech.** `bench/bench.py` times the service through a real pipeline (TTSStartedFrame to the first TTSAudioRawFrame,
then to TTSStoppedFrame) against raw WebSocket calls to the same API, one after the other. From a Mac on a home connection to
`api.vartaloop.ai` (Mumbai), 2 January 2027, 10 rounds, warm prefill cache:

| path | text | first audio p50 ms | first audio p95 ms | whole reply p50 ms | audio s |
|---|---|---|---|---|---|
| raw WebSocket | 1 sentence | 57.2 | 68.6 | 289 | 2.24 |
| service | 1 sentence | 54.8 | 68.6 | 290 | 2.16 |
| raw WebSocket | 3 sentences | 55.3 | 88.8 | 1342 | 12.58 |
| service | 3 sentences | 53.3 | 59.6 | 1391 | 13.08 |

The service adds nothing that can be told from chance. A reply of three sentences is three utterances sent back to back, so
its audio flows without a gap between them.

## Tests

```bash
uv run --with pytest --with pytest-asyncio pytest tests     # fake Vartaloop servers speak the real protocols
```

## Docs

`docs/vartaloop.mdx` and `docs/vartaloop-stt.mdx` are the service pages for
[pipecat-ai/docs](https://github.com/pipecat-ai/docs).
