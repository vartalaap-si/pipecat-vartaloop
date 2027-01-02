#
# Copyright (c) 2026, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Tests for VartaloopTTSService and VartaloopHttpTTSService against a fake Vartaloop server.

The fake speaks the real wire protocol: one JSON message per utterance in, then ``start``,
binary PCM frames, ``first_audio_ms`` and ``end`` events out, all tagged with the utterance's
``request_id``; errors are ``error`` events with a ``status``.
"""

import asyncio
import json
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field

import pytest
from pipecat.expressive.expression import ExpressionDelivery, ExpressionSound
from pipecat.frames.frames import (
    AggregatedTextFrame,
    ErrorFrame,
    InterruptionFrame,
    LLMFullResponseEndFrame,
    LLMFullResponseStartFrame,
    LLMTextFrame,
    TTSAudioRawFrame,
    TTSSpeakFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
    TTSTextFrame,
    TTSUpdateSettingsFrame,
)
from pipecat.observers.base_observer import BaseObserver, FramePushed
from pipecat.tests.utils import SleepFrame, run_test
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from pipecat_vartaloop._tags import ENGLISH_SOUNDS, HINGLISH_MOODS, HINGLISH_SOUNDS, MOODS, SOUNDS
from pipecat_vartaloop.expression import _VOCABULARY, VartaloopExpressionAdapter
from pipecat_vartaloop.tts import (
    VARTALOOP_SAMPLE_RATE,
    VartaloopHttpTTSService,
    VartaloopTTSService,
    _utterance_body,
)

FRAME = b"\x01\x00" * 1920  # one 80 ms pcm16 frame at 24 kHz


@dataclass
class _FakeVartaloop:
    """A Vartaloop WebSocket server: utterances are served in order, each as start/audio/end."""

    frames_per_utterance: int = 2
    # request_ids to answer with this error event instead of audio (by arrival index)
    error_at: dict[int, dict] = field(default_factory=dict)
    received: list[dict] = field(default_factory=list)
    headers: list[dict] = field(default_factory=list)
    connections: int = 0
    # send an error of an utterance that is not the client's as soon as it connects
    stale_error: bool = False
    # how long the server takes for a frame, and for every handshake but the first
    frame_s: float = 0.0
    handshake_s: float = 0.0
    frames_sent: int = 0

    async def check(self, websocket, request):
        if self.connections:
            await asyncio.sleep(self.handshake_s)

    async def handle(self, websocket):
        self.connections += 1
        self.headers.append(dict(websocket.request.headers))
        if self.stale_error:
            await websocket.send(
                json.dumps({"type": "error", "request_id": "old", "status": 503, "error": "busy"})
            )
        try:
            async for raw in websocket:
                msg = json.loads(raw)
                self.received.append(msg)
                index = len(self.received) - 1
                rid = msg["request_id"]
                if index in self.error_at:
                    await websocket.send(
                        json.dumps({"type": "error", "request_id": rid, **self.error_at[index]})
                    )
                    continue
                await websocket.send(
                    json.dumps(
                        {
                            "type": "start",
                            "request_id": rid,
                            "voice": msg["voice"],
                            "format": "pcm16",
                            "chunks": 1,
                            "normalized": msg["text"],
                        }
                    )
                )
                await websocket.send(json.dumps({"type": "chunk", "request_id": rid, "chunk": 0}))
                # like the real server, it does not read while it speaks
                websocket.transport.pause_reading()
                for i in range(self.frames_per_utterance):
                    await websocket.send(FRAME)
                    self.frames_sent += 1
                    await asyncio.sleep(self.frame_s)
                    if i == 0:
                        await websocket.send(
                            json.dumps({"type": "first_audio_ms", "request_id": rid, "ms": 21.5})
                        )
                await websocket.send(
                    json.dumps({"type": "end", "request_id": rid, "audio_s": 0.16, "ttfa_ms": 18})
                )
                websocket.transport.resume_reading()
        except ConnectionClosed:
            pass


async def _serve(fake: _FakeVartaloop):
    server = await serve(fake.handle, "127.0.0.1", 0, process_request=fake.check)
    port = server.sockets[0].getsockname()[1]
    return server, f"ws://127.0.0.1:{port}/v1/tts/stream"


@asynccontextmanager
async def _serving(fake: _FakeVartaloop):
    server, url = await _serve(fake)
    try:
        yield url
    finally:
        server.close()
        await server.wait_closed()


def _ws_service(url: str, **settings) -> VartaloopTTSService:
    return VartaloopTTSService(
        api_key="vt_live_test", url=url, settings=VartaloopTTSService.Settings(**settings)
    )


@pytest.mark.asyncio
async def test_turn_is_started_spoken_and_stopped_in_order():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url, voice="sahil", digits="hi")
        down, _ = await run_test(
            tts,
            frames_to_send=[TTSSpeakFrame("नमस्ते, आपका loan approve हो गया है।"), SleepFrame(0.3)],
        )
    finally:
        server.close()
        await server.wait_closed()

    types = [type(f) for f in down]
    assert TTSStartedFrame in types and TTSStoppedFrame in types and TTSTextFrame in types
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert len(audio) == 2
    assert all(f.sample_rate == VARTALOOP_SAMPLE_RATE and f.audio == FRAME for f in audio)
    started = types.index(TTSStartedFrame)
    stopped = types.index(TTSStoppedFrame)
    assert started < types.index(TTSAudioRawFrame) < stopped

    # the message carries the settings, the key rides on the handshake
    assert len(fake.received) == 1
    msg = fake.received[0]
    assert msg["voice"] == "sahil" and msg["digits"] == "hi" and msg["format"] == "pcm16"
    assert "style" not in msg  # neutral expression sends nothing
    assert fake.headers[0]["authorization"] == "Bearer vt_live_test"


@pytest.mark.asyncio
async def test_each_sentence_is_its_own_utterance_and_the_turn_closes_after_the_last():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url)
        down, _ = await run_test(
            tts,
            frames_to_send=[
                LLMFullResponseStartFrame(),
                LLMTextFrame("पहला वाक्य "),
                LLMTextFrame("है। दूसरा "),
                LLMTextFrame("वाक्य है। तीसरा वाक्य है।"),
                LLMFullResponseEndFrame(),
                SleepFrame(0.5),
            ],
        )
    finally:
        server.close()
        await server.wait_closed()

    assert [m["text"].strip() for m in fake.received] == [
        "पहला वाक्य है।",
        "दूसरा वाक्य है।",
        "तीसरा वाक्य है।",
    ]
    assert len({m["request_id"] for m in fake.received}) == 3
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert len(audio) == 6
    stops = [f for f in down if isinstance(f, TTSStoppedFrame)]
    assert len(stops) == 1
    assert down.index(stops[0]) > down.index(audio[-1])


@pytest.mark.asyncio
async def test_settings_update_applies_to_the_next_utterance_without_reconnecting():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url)
        await run_test(
            tts,
            frames_to_send=[
                TTSSpeakFrame("Hello there."),
                SleepFrame(0.2),
                TTSUpdateSettingsFrame(
                    delta=VartaloopTTSService.Settings(
                        voice="sahil", expression="excited", speed=1.2, profile="telephony"
                    )
                ),
                TTSSpeakFrame("Hello again."),
                SleepFrame(0.3),
            ],
        )
    finally:
        server.close()
        await server.wait_closed()

    first, second = fake.received
    assert first["voice"] == "saanvi" and "style" not in first and "speed" not in first
    assert second["voice"] == "sahil"
    assert second["style"] == "excited"  # the API's name for the expression
    assert second["speed"] == 1.2
    assert second["profile"] == "telephony"
    assert fake.connections == 1


@pytest.mark.asyncio
async def test_a_server_error_is_reported_and_the_turn_still_closes():
    fake = _FakeVartaloop(error_at={0: {"status": 503, "retry_after": 1, "error": "busy"}})
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url)
        down, up = await run_test(
            tts, frames_to_send=[TTSSpeakFrame("Hello there."), SleepFrame(0.3)]
        )
    finally:
        server.close()
        await server.wait_closed()

    errors = [f for f in up if isinstance(f, ErrorFrame)]
    assert errors and "503" in errors[0].error and "busy" in errors[0].error
    assert not [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert [type(f) for f in down].count(TTSStoppedFrame) == 1


@pytest.mark.asyncio
async def test_a_stale_error_of_another_utterance_is_ignored():
    fake = _FakeVartaloop(stale_error=True)
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url)
        down, up = await run_test(
            tts, frames_to_send=[TTSSpeakFrame("Hello there."), SleepFrame(0.3)]
        )
    finally:
        server.close()
        await server.wait_closed()

    assert not [f for f in up if isinstance(f, ErrorFrame)]
    assert len([f for f in down if isinstance(f, TTSAudioRawFrame)]) == 2


def test_utterance_body_sends_only_what_differs_from_the_server_defaults():
    settings = VartaloopTTSService(api_key="k")._settings
    assert _utterance_body(settings, text="hi", request_id="r") == {
        "text": "hi",
        "voice": "saanvi",
        "format": "pcm16",
        "request_id": "r",
        "digits": "auto",
    }
    settings = VartaloopTTSService(
        api_key="k",
        settings=VartaloopTTSService.Settings(
            voice="meera",
            expression="whisper",
            digits="en",
            speed=0.9,
            temperature=0.4,
            seed=3,
            postfx=False,
            profile="telephony",
            raw=True,
        ),
    )._settings
    body = _utterance_body(settings, text="hi", request_id="r")
    assert body["voice"] == "meera"
    assert body["style"] == "whisper"
    assert body["digits"] == "en"
    assert body["speed"] == 0.9
    assert body["temperature"] == 0.4
    assert body["seed"] == 3
    assert body["postfx"] is False
    assert body["profile"] == "telephony"
    assert body["raw"] is True
    assert "model" not in body  # the server picks the model from the voice


def test_settings_aliases_map_the_api_names():
    delta = VartaloopTTSService.Settings.from_mapping({"style": "sad", "pace": 1.3})
    assert delta.expression == "sad"
    assert delta.speed == 1.3


class _ChunkedBody:
    def __init__(self, chunks):
        self._chunks = chunks

    async def iter_any(self):
        for c in self._chunks:
            await asyncio.sleep(0)
            yield c


class _Response:
    def __init__(self, status, chunks=(), text=""):
        self.status = status
        self.content = _ChunkedBody(chunks)
        self._text = text

    async def text(self):
        return self._text

    async def __aenter__(self):
        return self

    async def __aexit__(self, *exc):
        return False


class _Session:
    def __init__(self, response):
        self.response = response
        self.calls = []

    def post(self, url, *, json, headers):
        self.calls.append((url, json, headers))
        return self.response


@pytest.mark.asyncio
@pytest.mark.parametrize("rate", [8000, 16000, 48000])
async def test_a_call_gets_the_audio_at_its_own_rate(rate):
    """The API sends 24 kHz; a phone line runs at 8."""
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        tts = VartaloopTTSService(api_key="vt_live_test", url=url, sample_rate=rate)
        down, up = await run_test(
            tts, frames_to_send=[TTSSpeakFrame("नमस्ते, कैसे हैं आप?"), SleepFrame(0.3)]
        )
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert audio and {f.sample_rate for f in audio} == {rate}
    expected = 2 * len(FRAME) * rate // VARTALOOP_SAMPLE_RATE
    assert abs(sum(len(f.audio) for f in audio) - expected) <= 0.1 * expected
    assert not [f for f in up if isinstance(f, ErrorFrame)]


@pytest.mark.asyncio
async def test_http_service_streams_the_chunked_body_as_it_arrives():
    session = _Session(_Response(200, chunks=[FRAME[:100], FRAME[100:], FRAME]))
    tts = VartaloopHttpTTSService(
        api_key="vt_live_test",
        aiohttp_session=session,
        sample_rate=VARTALOOP_SAMPLE_RATE,
        settings=VartaloopHttpTTSService.Settings(voice="sahil", expression="excited"),
    )
    down, _ = await run_test(tts, frames_to_send=[TTSSpeakFrame("Hello there."), SleepFrame(0.2)])

    url, payload, headers = session.calls[0]
    assert url == "https://api.vartaloop.ai/v1/tts"
    assert payload["voice"] == "sahil" and payload["style"] == "excited"
    assert payload["format"] == "pcm16" and payload["stream"] is True
    assert headers["Authorization"] == "Bearer vt_live_test"
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert b"".join(f.audio for f in audio) == FRAME + FRAME
    # the first chunk is forwarded without waiting for the rest
    assert len(audio) == 3
    types = [type(f) for f in down]
    assert (
        types.index(TTSStartedFrame) < types.index(TTSAudioRawFrame) < types.index(TTSStoppedFrame)
    )


@pytest.mark.asyncio
async def test_http_service_reports_a_non_200():
    session = _Session(_Response(401, text='{"error":"invalid api key"}'))
    tts = VartaloopHttpTTSService(api_key="bad", aiohttp_session=session)
    down, up = await run_test(tts, frames_to_send=[TTSSpeakFrame("Hello there."), SleepFrame(0.2)])
    errors = [f for f in up if isinstance(f, ErrorFrame)]
    assert errors and "401" in errors[0].error
    assert not [f for f in down if isinstance(f, TTSAudioRawFrame)]


# interruptions


class _Arrivals(BaseObserver):
    """When the last processor got a frame of each kind."""

    def __init__(self):
        super().__init__()
        self.at: dict[type, float] = {}

    async def on_push_frame(self, data: FramePushed):
        if isinstance(data.source, VartaloopTTSService):
            self.at[type(data.frame)] = time.perf_counter()


def _reply(*chunks: str) -> list:
    return [LLMFullResponseStartFrame(), *map(LLMTextFrame, chunks), LLMFullResponseEndFrame()]


@pytest.mark.asyncio
async def test_an_interruption_is_passed_on_at_once_and_stops_the_server():
    """The transport stops the bot when the interruption reaches it, so it must not wait for the
    next connection, here half a second."""
    fake = _FakeVartaloop(frames_per_utterance=100, frame_s=0.01, handshake_s=0.5)
    arrivals = _Arrivals()
    interrupted = {}

    async with _serving(fake) as url:
        tts = _ws_service(url, voice="sahil")
        handle = tts._handle_interruption

        async def timed(frame, direction):
            interrupted["at"] = time.perf_counter()
            await handle(frame, direction)
            interrupted["frames"] = fake.frames_sent

        tts._handle_interruption = timed
        down, _ = await run_test(
            tts,
            frames_to_send=[
                *_reply("एक लंबा जवाब। ", "और उसका दूसरा वाक्य।"),
                SleepFrame(0.2),
                InterruptionFrame(),
                SleepFrame(0.2),
                *_reply("नया जवाब।"),
                SleepFrame(1.6),
            ],
            observers=[arrivals],
        )

    assert arrivals.at[InterruptionFrame] - interrupted["at"] < 0.1
    # the server stopped within a few frames, and never began the second sentence
    assert fake.frames_sent - 100 < interrupted["frames"] + 5
    assert [m["text"] for m in fake.received] == ["एक लंबा जवाब।", "नया जवाब।"]
    # the next reply waited for the connection that was being opened instead of opening another
    assert fake.connections == 2
    last = max(i for i, f in enumerate(down) if isinstance(f, TTSStartedFrame))
    assert len([f for f in down[last:] if isinstance(f, TTSAudioRawFrame)]) == 100
    assert isinstance(down[-1], TTSStoppedFrame) or TTSStoppedFrame in map(type, down[last:])


@pytest.mark.asyncio
async def test_an_interruption_between_replies_keeps_the_connection():
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        frames = [*_reply("एक।"), SleepFrame(0.3), InterruptionFrame(), *_reply("दो।")]
        await run_test(_ws_service(url), frames_to_send=[*frames, SleepFrame(0.3)])
    assert fake.connections == 1
    assert [m["text"] for m in fake.received] == ["एक।", "दो।"]


@pytest.mark.asyncio
async def test_an_interruption_with_nothing_in_flight_keeps_the_connection():
    """The LLM is still writing, and everything it has written so far has been synthesised."""
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        frames = [
            LLMFullResponseStartFrame(),
            LLMTextFrame("पहला वाक्य। दूसरा"),
            SleepFrame(0.3),
            InterruptionFrame(),
            *_reply("दो।"),
            SleepFrame(0.3),
        ]
        await run_test(_ws_service(url), frames_to_send=frames)
    assert fake.connections == 1
    assert [m["text"] for m in fake.received] == ["पहला वाक्य।", "दो।"]


@pytest.mark.asyncio
async def test_speech_that_must_not_be_interrupted_is_spoken_to_its_end():
    fake = _FakeVartaloop(frames_per_utterance=20, frame_s=0.01)
    notice = TTSSpeakFrame("यह कॉल record की जा रही है।")
    notice.interruptible = False
    async with _serving(fake) as url:
        down, _ = await run_test(
            _ws_service(url),
            frames_to_send=[
                notice,
                *_reply("और यह जवाब रोका जा सकता है।"),
                SleepFrame(0.1),
                InterruptionFrame(),
                SleepFrame(2.5),
            ],
        )
    assert fake.connections == 1
    started = next(f for f in down if isinstance(f, TTSStartedFrame))
    audio = [f for f in down if isinstance(f, TTSAudioRawFrame)]
    assert len([f for f in audio if f.context_id == started.context_id]) == 20
    assert len(audio) == 20


# hesitations: three dots on Hinglish v6


async def _sent(voice: str, *chunks: str, **params) -> list[str]:
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        await _speak_reply(_ws_service(url, voice=voice), list(chunks), **params)
    return [" ".join(m["text"].split()) for m in fake.received]


@pytest.mark.asyncio
async def test_a_hesitation_is_spoken_in_one_piece_on_hinglish_v6():
    reply = "हाँ जी, मुझे लगता है... कि parcel कल पहुँचेगा। अम्म… Aapka नंबर? शाम को... साढ़े चार बजे..."
    chunks = [reply[i : i + 5] for i in range(0, len(reply), 5)]
    assert await _sent("hx6_bela", *chunks) == [
        "हाँ जी, मुझे लगता है... कि parcel कल पहुँचेगा।",
        "अम्म… Aapka नंबर?",
        "शाम को... साढ़े चार बजे...",
    ]
    # the other voices read the dots as a full stop
    for voice in ("hx_bela", "saanvi"):
        assert (await _sent(voice, *chunks))[0] == "हाँ जी, मुझे लगता है..."


@pytest.mark.asyncio
async def test_a_reply_that_is_only_a_hesitation_is_spoken():
    assert await _sent("hx6_bela", "अम्म...") == ["अम्म..."]
    assert await _sent("hx6_bela", "अम्म... ", "हाँ... ") == ["अम्म... हाँ..."]


@pytest.mark.asyncio
async def test_a_hesitation_with_tags_stays_in_one_piece():
    assert await _sent("hx6_bela", "<softly> देखिए... </softly> मैं देखती हूँ। ठीक है।") == [
        "<softly> देखिए... </softly> मैं देखती हूँ।",
        "ठीक है।",
    ]
    sent = await _sent(
        "hx6_bela",
        "<<sad>> मुझे लगता है... कि देर होगी। [[sigh]] माफ़ कीजिए।",
        enable_expressive_conversation=True,
    )
    assert sent[0] == "<sad> मुझे लगता है... कि देर होगी। </sad>"
    assert "<sighs>" in sent[1]


@pytest.mark.asyncio
async def test_an_interrupted_hesitation_is_forgotten():
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        frames = [
            LLMFullResponseStartFrame(),
            LLMTextFrame("मुझे लगता है... कि"),
            SleepFrame(0.1),
            InterruptionFrame(),
            *_reply("जी, बताइए।"),
            SleepFrame(0.3),
        ]
        await run_test(_ws_service(url, voice="hx6_bela"), frames_to_send=frames)
    assert [m["text"] for m in fake.received] == ["जी, बताइए।"]


@pytest.mark.asyncio
async def test_the_voice_of_the_moment_decides_about_hesitations():
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        delta = VartaloopTTSService.Settings(voice="hx6_bela")
        frames = [
            *_reply("रुकिए... देखती हूँ।"),
            SleepFrame(0.3),
            TTSUpdateSettingsFrame(delta=delta),
            *_reply("रुकिए... देखती हूँ।"),
            SleepFrame(0.3),
        ]
        await run_test(_ws_service(url, voice="saanvi"), frames_to_send=frames)
    assert [(m["voice"], m["text"]) for m in fake.received] == [
        ("saanvi", "रुकिए..."),
        ("saanvi", "देखती हूँ।"),
        ("hx6_bela", "रुकिए... देखती हूँ।"),
    ]


# expressive voices (hx6_ Hinglish v6, x_ English (US), hx_ Hinglish v5)


async def _speak_reply(tts, chunks: list[str], **params) -> list:
    from pipecat.pipeline.worker import PipelineParams

    down, _ = await run_test(
        tts,
        frames_to_send=[
            LLMFullResponseStartFrame(),
            *[LLMTextFrame(c) for c in chunks],
            LLMFullResponseEndFrame(),
            SleepFrame(0.6),
        ],
        pipeline_params=PipelineParams(**params) if params else None,
    )
    return down


@pytest.mark.asyncio
async def test_a_mood_spanning_sentences_reaches_every_sentence_and_no_tag_is_sent_alone():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    reply = (
        "<warm> Namaste, Aurelian mein swagat hai. Aapka suite taiyaar hai. </warm> "
        "<whispers> Ek baat bataun? Aaj kuch khaas hai. </whispers> <laughs>"
    )
    try:
        tts = _ws_service(url, voice="hx6_bela")
        await _speak_reply(tts, [reply[i : i + 7] for i in range(0, len(reply), 7)])
    finally:
        server.close()
        await server.wait_closed()

    texts = [m["text"].strip() for m in fake.received]
    assert texts[:4] == [
        "<warm> Namaste, Aurelian mein swagat hai.",
        "<warm> Aapka suite taiyaar hai.",
        "<whispers> Ek baat bataun?",
        "<whispers> Aaj kuch khaas hai.",
    ]
    # the tail is spoken (alone or with the last sentence), never a closing tag on its own
    assert "<laughs>" in " ".join(texts[3:])
    assert all(t not in ("</whispers>", "</warm>") for t in texts)
    assert all("style" not in m for m in fake.received)


@pytest.mark.asyncio
async def test_expression_on_an_expressive_voice_is_a_mood_around_untagged_sentences():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url, voice="x_becca", expression="whisper")
        await _speak_reply(tts, ["It is a secret. ", "<excited> Tell nobody! </excited>"])
    finally:
        server.close()
        await server.wait_closed()
    assert [m["text"].strip() for m in fake.received] == [
        "<whispers> It is a secret. </whispers>",
        # the aggregator cuts the closing tag off; it is not sent on its own
        "<excited> Tell nobody!",
    ]
    assert all("style" not in m for m in fake.received)


@pytest.mark.asyncio
async def test_tags_are_removed_for_a_voice_that_would_read_them_aloud():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url, voice="saanvi")
        await _speak_reply(tts, ["<warm> Namaste, <laughs> kaise ho? </warm>"])
    finally:
        server.close()
        await server.wait_closed()
    assert [m["text"].strip() for m in fake.received] == ["Namaste, kaise ho?"]


@pytest.mark.asyncio
@pytest.mark.parametrize("voice", ["hx6_bela", "saanvi"])
async def test_clients_are_shown_the_words_and_the_context_keeps_the_tags(voice):
    """Pipecat shows a frame's ``text`` and puts its ``raw_text`` into the context."""
    reply = "<cheerful> Namaste! </cheerful> <chuckles> Kaise ho? 3 < 5."
    fake = _FakeVartaloop()
    async with _serving(fake) as url:
        down = await _speak_reply(_ws_service(url, voice=voice), [reply])
    shown = [f for f in down if isinstance(f, AggregatedTextFrame)]
    for kind in (AggregatedTextFrame, TTSTextFrame):  # before it is spoken, and after
        frames = [f for f in shown if type(f) is kind]
        assert " ".join(f.text for f in frames).split() == [
            "Namaste!",
            "Kaise",
            "ho?",
            "3",
            "<",
            "5.",
        ]
        assert " ".join(f.raw_text for f in frames).split() == reply.split()


@pytest.mark.asyncio
async def test_expressive_conversation_tags_are_written_in_vartaloop_markup():
    fake = _FakeVartaloop()
    server, url = await _serve(fake)
    try:
        tts = _ws_service(url, voice="hx6_sahil")
        assert isinstance(tts.get_expression_adapter(), VartaloopExpressionAdapter)
        await _speak_reply(
            tts,
            [
                "<<warm>> Namaste! [[laugh]] Aapka ",
                "<<slow: code A 4. B 7.>> hai. [[pause 900]] Bye.",
            ],
            enable_expressive_conversation=True,
        )
    finally:
        server.close()
        await server.wait_closed()
    sent = " | ".join(" ".join(m["text"].split()) for m in fake.received)
    assert "<friendly> Namaste! </friendly>" in sent  # "warm" does little on this voice
    assert "<laughs>" in sent
    # one mood at a time, and the sentence end inside the tag cuts nothing
    assert "<friendly> Aapka </friendly> <slow> code A 4. B 7. </slow>" in sent
    assert "<longpause>" in sent
    assert "<<" not in sent and "[[" not in sent


@pytest.mark.parametrize("hinglish", [False, True])
def test_the_adapter_only_names_moods_and_sounds_the_voice_performs(hinglish):
    adapter = VartaloopExpressionAdapter(hinglish=hinglish)
    caps = adapter.capabilities()
    moods = {t.name for t in caps.delivery}
    sounds = {t.name for t in caps.sounds}
    assert moods == (HINGLISH_MOODS if hinglish else MOODS)
    assert sounds == (HINGLISH_SOUNDS if hinglish else ENGLISH_SOUNDS)
    assert (len(moods), len(sounds)) == ((49, 14) if hinglish else (82, 12))
    for universal, names in _VOCABULARY.items():
        assert all(n in MOODS | SOUNDS for n in names), universal

    # every universal delivery is performed, except what no voice does
    assert {d for d in ExpressionDelivery if not caps.delivery_name(d)} == {"singing"}
    assert all(caps.delivery_name(d) in moods for d in ExpressionDelivery if d != "singing")
    assert caps.sound_name(ExpressionSound.LAUGH) == "laughs"
    assert caps.sound_name(ExpressionSound.BREATH) == (None if hinglish else "breath")
    assert caps.sound_name(ExpressionSound.HUM) == ("hums" if hinglish else None)
    assert caps.delivery_name("warm") == ("friendly" if hinglish else "warm")

    assert adapter.format_pause(600).strip() == "<pause>"
    assert adapter.format_pause(1500).strip() == "<longpause>"
    assert adapter.format_text("Hi.", ["sad"], None).strip() == "<sad> Hi. </sad>"


def test_the_adapter_is_used_only_on_expressive_voices():
    tts = VartaloopHttpTTSService(
        api_key="k", settings=VartaloopHttpTTSService.Settings(voice="saanvi")
    )
    assert not isinstance(tts.get_expression_adapter(), VartaloopExpressionAdapter)
    tts = VartaloopHttpTTSService(
        api_key="k", settings=VartaloopHttpTTSService.Settings(voice="x_stanley")
    )
    assert isinstance(tts.get_expression_adapter(), VartaloopExpressionAdapter)


def test_an_expressive_voice_never_gets_a_style():
    for voice in ("hx6_bela", "hx6_bela_human", "hx_bela", "x_becca"):
        s = VartaloopTTSService.Settings(voice=voice, expression="excited")
        assert "style" not in _utterance_body(s, text="x", request_id="r")
    s = VartaloopTTSService.Settings(voice="saanvi", expression="excited")
    assert _utterance_body(s, text="x", request_id="r")["style"] == "excited"


def test_other_fields_of_the_api_go_through_extra():
    s = VartaloopTTSService.Settings(voice="hx6_bela", extra={"pitch": -1, "text": "no"})
    body = _utterance_body(s, text="हाँ।", request_id="r")
    assert (body["pitch"], body["text"]) == (-1, "हाँ।")


def test_roman_hindi_is_sent_only_when_off():
    s = VartaloopTTSService.Settings(voice="saanvi", roman_hindi="auto")
    assert "roman_hindi" not in _utterance_body(s, text="x", request_id="r")
    s = VartaloopTTSService.Settings(voice="saanvi", roman_hindi="off")
    assert _utterance_body(s, text="x", request_id="r")["roman_hindi"] == "off"
