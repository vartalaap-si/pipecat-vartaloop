#
# Copyright (c) 2027, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Tests for VartaloopSTTService against a fake Vartaloop server.

The fake speaks the real wire protocol: audio in as binary messages and ``finalize``, ``expect``
and ``end`` as JSON, ``partial`` and ``final`` events out, with their times counted from the
connection's first audio.
"""

import asyncio
import json
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from http import HTTPStatus
from urllib.parse import parse_qs, urlsplit

import pytest
from pipecat.frames.frames import (
    ErrorFrame,
    InputAudioRawFrame,
    InterimTranscriptionFrame,
    MetricsFrame,
    STTMuteFrame,
    STTUpdateSettingsFrame,
    TranscriptionFinalizedFrame,
    TranscriptionFrame,
    UserStoppedSpeakingFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.metrics.metrics import STTUsageMetricsData, TTFBMetricsData
from pipecat.pipeline.worker import PipelineParams
from pipecat.tests.utils import SleepFrame, run_test
from pipecat.transcriptions.language import Language
from websockets.asyncio.server import serve
from websockets.exceptions import ConnectionClosed

from pipecat_vartaloop.stt import VartaloopSTTService

RATE = 16000


def _pcm(ms: int, value: int = 1) -> bytes:
    return value.to_bytes(2, "little") * (RATE * ms // 1000)


def _audio(ms: int = 20, value: int = 1, rate: int = RATE) -> InputAudioRawFrame:
    pcm = value.to_bytes(2, "little") * (rate * ms // 1000)
    return InputAudioRawFrame(audio=pcm, sample_rate=rate, num_channels=1)


def _started() -> VADUserStartedSpeakingFrame:
    return VADUserStartedSpeakingFrame(start_secs=0.2)


def _stopped() -> VADUserStoppedSpeakingFrame:
    return VADUserStoppedSpeakingFrame(stop_secs=0.2)


@dataclass
class _Connection:
    """What the server got on one connection."""

    query: dict[str, str]
    headers: dict[str, str]
    messages: list = field(default_factory=list)

    @property
    def audio(self) -> bytes:
        return b"".join(m for m in self.messages if isinstance(m, bytes))

    @property
    def ms(self) -> int:
        """Where the connection's clock stands."""
        return len(self.audio) // 2 * 1000 // int(self.query["format"].split("rate=")[1])

    @property
    def controls(self) -> list[dict]:
        return [m for m in self.messages if isinstance(m, dict)]


@dataclass
class _FakeVartaloop:
    """A Vartaloop server. Every ``finalize`` is answered with the next of ``texts``."""

    texts: list[str] = field(default_factory=list)
    answer_after: float = 0.0
    # how long a handshake takes, from the second one on
    handshake_s: float = 0.0
    # answer the handshakes with these instead (by arrival index)
    refuse: dict[int, tuple[int, str]] = field(default_factory=dict)
    # what to do when a message arrives: (connection index, connection, websocket, message)
    script: object = None
    connections: list[_Connection] = field(default_factory=list)
    handshakes: int = 0

    async def check(self, websocket, request):
        index = self.handshakes
        self.handshakes += 1
        if index:
            await asyncio.sleep(self.handshake_s)
        if index in self.refuse:
            status, body = self.refuse[index]
            return websocket.respond(HTTPStatus(status), body)
        return None

    @staticmethod
    def event(kind: str, text: str = "", **more) -> str:
        return json.dumps(
            {"type": kind, "text": text, "spoken": text, "start_ms": 0, "end_ms": 0, "words": []}
            | more
        )

    async def final(self, websocket, connection: _Connection, text: str | None = None, **more):
        if text is None:
            text = self.texts.pop(0) if self.texts else ""
        more = {"end_ms": connection.ms, "from_finalize": False, "speech_final": True} | more
        await websocket.send(self.event("final", text, **more))

    async def handle(self, websocket):
        url = urlsplit(websocket.request.path)
        connection = _Connection(
            query={k: v[0] for k, v in parse_qs(url.query).items()},
            headers=dict(websocket.request.headers),
        )
        self.connections.append(connection)
        index = len(self.connections) - 1
        try:
            async for raw in websocket:
                message = raw if isinstance(raw, bytes) else json.loads(raw)
                connection.messages.append(message)
                if self.script and await self.script(index, connection, websocket, message):
                    continue
                if message == {"type": "finalize"}:
                    at = connection.ms
                    await asyncio.sleep(self.answer_after)
                    await self.final(websocket, connection, end_ms=at, from_finalize=True)
                elif message == {"type": "end"}:
                    if self.texts:
                        await self.final(websocket, connection)
                    return
        except ConnectionClosed:
            pass


@asynccontextmanager
async def _serve(fake: _FakeVartaloop):
    async with serve(fake.handle, "127.0.0.1", 0, process_request=fake.check) as server:
        yield f"ws://127.0.0.1:{server.sockets[0].getsockname()[1]}/v1/stt/stream"


def _service(url: str, *, settings: dict | None = None, **kwargs) -> VartaloopSTTService:
    return VartaloopSTTService(
        api_key="vt_live_test",
        url=url,
        settings=VartaloopSTTService.Settings(**(settings or {})),
        # a test does not wait seconds between two attempts to reconnect
        reconnect_backoff_min_wait=0.05,
        reconnect_backoff_max_wait=0.05,
        **kwargs,
    )


async def _run(service: VartaloopSTTService, frames: list, **params):
    return await run_test(
        service,
        frames_to_send=frames,
        pipeline_params=PipelineParams(audio_in_sample_rate=RATE, **params),
    )


def _texts(frames, kind=TranscriptionFrame) -> list[str]:
    return [f.text for f in frames if type(f) is kind]


@pytest.mark.asyncio
async def test_audio_goes_out_as_it_comes_with_the_settings_and_the_key():
    fake = _FakeVartaloop()
    async with _serve(fake) as url:
        await _run(_service(url), [_audio(value=i) for i in range(1, 6)] + [SleepFrame(0.1)])

    (connection,) = fake.connections
    assert connection.query == {
        "format": "audio/l16;rate=16000",
        "language": "hi",
        "script": "native",
        "endpointing": "160",
    }
    assert connection.headers["authorization"] == "Bearer vt_live_test"
    assert "sec-websocket-extensions" not in connection.headers
    # one message per frame, neither collected nor cut
    assert connection.messages == [_pcm(20, i) for i in range(1, 6)] + [{"type": "end"}]


@pytest.mark.asyncio
async def test_every_setting_reaches_the_server():
    fake = _FakeVartaloop()
    settings = {
        "language": Language.EN_IN,
        "script": "roman",
        "endpointing_ms": 0,
        "expect": "digits",
        "verbatim": True,
    }
    async with _serve(fake) as url:
        await _run(_service(url, settings=settings), [_audio(), SleepFrame(0.1)])

    (connection,) = fake.connections
    assert connection.query == {
        "format": "audio/l16;rate=16000",
        "language": "en",
        "script": "roman",
        "verbatim": "true",
    }
    assert connection.messages[0] == {"type": "expect", "expect": "digits"}


@pytest.mark.asyncio
async def test_transcripts_arrive_while_speaking_and_the_last_one_is_finalized():
    async def partials(index, connection, websocket, message):
        if connection.messages == [_pcm(20)]:
            await websocket.send(fake.event("partial"))  # nothing heard yet
            await websocket.send(fake.event("partial", "मेरा"))
            await websocket.send(fake.event("partial", "मेरा order"))

    fake = _FakeVartaloop(texts=["मेरा order कहाँ है?"], script=partials)
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [_started(), _audio(), SleepFrame(0.1), _audio(), _stopped(), SleepFrame(0.1)],
            enable_metrics=True,
            enable_usage_metrics=True,
        )

    assert _texts(down, InterimTranscriptionFrame) == ["मेरा", "मेरा order"]
    (final,) = [f for f in down if type(f) is TranscriptionFrame]
    assert final.text == "मेरा order कहाँ है?"
    assert final.finalized
    assert final.language == Language.HI
    assert final.result["from_finalize"]
    assert fake.connections[0].controls == [{"type": "finalize"}, {"type": "end"}]

    metrics = [d for f in down if isinstance(f, MetricsFrame) for d in f.data]
    (ttfb,) = [d for d in metrics if isinstance(d, TTFBMetricsData) and d.value]
    assert 0.2 <= ttfb.value < 0.4  # from the end of speech, which was stop_secs ago
    (usage,) = [d for d in metrics if isinstance(d, STTUsageMetricsData)]
    assert usage.value.audio_seconds == pytest.approx(0.04)
    assert [f for f in down[: down.index(final)] if isinstance(f, MetricsFrame) and usage in f.data]


@pytest.mark.asyncio
async def test_text_that_a_pause_ended_is_finalized_by_the_empty_answer():
    async def pause(index, connection, websocket, message):
        if connection.ms == 40 and isinstance(message, bytes):
            await fake.final(websocket, connection, "ठीक है।", silence_ms=160)

    fake = _FakeVartaloop(script=pause)
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [_started(), _audio(), _audio(), SleepFrame(0.1), _stopped(), SleepFrame(0.1)],
        )

    (text,) = [f for f in down if type(f) is TranscriptionFrame]
    assert text.text == "ठीक है।"
    assert not text.finalized  # the user may go on
    kinds = [type(f) for f in down]
    assert kinds.count(TranscriptionFinalizedFrame) == 1
    assert kinds.index(TranscriptionFrame) < kinds.index(TranscriptionFinalizedFrame)


@pytest.mark.asyncio
async def test_a_late_answer_does_not_finalize_a_later_question():
    """The user goes on right after the VAD saw a pause: the answer to the first question comes
    after the second one was asked, and is not the last word."""

    async def late(index, connection, websocket, message):
        if message == {"type": "finalize"}:
            if connection.controls.count(message) == 2:
                await fake.final(websocket, connection, "एक", end_ms=20, from_finalize=True)
                await asyncio.sleep(0.1)
                await fake.final(websocket, connection, "दो", end_ms=40, from_finalize=True)
            return True

    fake = _FakeVartaloop(script=late)
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [_started(), _audio(), _stopped(), _started(), _audio(), _stopped(), SleepFrame(0.3)],
        )

    finals = [f for f in down if type(f) is TranscriptionFrame]
    assert [(f.text, f.finalized) for f in finals] == [("एक", False), ("दो", True)]


@pytest.mark.asyncio
async def test_an_answer_after_the_user_went_on_finalizes_nothing():
    fake = _FakeVartaloop(texts=["एक"], answer_after=0.1)
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [_started(), _audio(), _stopped(), SleepFrame(0.02), _started(), SleepFrame(0.2)],
        )

    (final,) = [f for f in down if type(f) is TranscriptionFrame]
    assert not final.finalized
    assert TranscriptionFinalizedFrame not in [type(f) for f in down]


@pytest.mark.asyncio
async def test_a_broken_connection_loses_no_audio():
    """Only what the last final covered is not sent again, and the question is asked again."""

    async def die(index, connection, websocket, message):
        if index == 0 and connection.ms == 40 and isinstance(message, bytes):
            await fake.final(websocket, connection, "एक", end_ms=20)
        if index == 0 and message == {"type": "finalize"}:
            websocket.transport.abort()
            return True

    fake = _FakeVartaloop(texts=["दो"], script=die)
    frames = [_started(), *(_audio(value=i) for i in range(1, 5)), SleepFrame(0.1), _stopped()]
    async with _serve(fake) as url:
        down, up = await _run(_service(url), [*frames, SleepFrame(0.3)])

    first, second = fake.connections
    assert first.audio == b"".join(_pcm(20, i) for i in range(1, 5))
    assert second.messages == [
        b"".join(_pcm(20, i) for i in range(2, 5)),
        {"type": "finalize"},
        {"type": "end"},
    ]
    finals = [f for f in down if type(f) is TranscriptionFrame]
    assert [(f.text, f.finalized) for f in finals] == [("एक", False), ("दो", True)]
    assert not [f for f in up if isinstance(f, ErrorFrame)]


@pytest.mark.asyncio
async def test_a_break_after_the_user_went_on_does_not_cut_the_new_words():
    """The question that was never answered is not asked again in the middle of a word."""

    async def die(index, connection, websocket, message):
        if index == 0:
            if connection.ms == 40:
                websocket.transport.abort()
            return True

    fake = _FakeVartaloop(texts=["एक दो"], script=die)
    async with _serve(fake) as url:
        await _run(
            _service(url),
            [
                _started(),
                _audio(value=1),
                _stopped(),
                SleepFrame(0.02),
                _started(),
                _audio(value=2),
                SleepFrame(0.2),
            ],
        )

    assert fake.connections[1].messages == [_pcm(20, 1) + _pcm(20, 2), {"type": "end"}]


@pytest.mark.asyncio
async def test_audio_that_arrives_while_reconnecting_is_kept():
    async def die(index, connection, websocket, message):
        if index == 0 and connection.ms == 40:
            websocket.transport.abort()
            return True

    fake = _FakeVartaloop(script=die, refuse={1: (503, '{"error": "busy"}')})
    frames = [_started()]
    for i in range(1, 11):
        frames += [_audio(value=i), SleepFrame(0.02)]
    async with _serve(fake) as url:
        _, up = await _run(_service(url), [*frames, SleepFrame(0.3)])

    first, second = fake.connections
    assert first.audio == b"".join(_pcm(20, i) for i in range(1, 3))
    assert second.audio == b"".join(_pcm(20, i) for i in range(1, 11))
    errors = [f.error for f in up if isinstance(f, ErrorFrame)]
    assert any("busy (503)" in e for e in errors)


@pytest.mark.asyncio
async def test_quiet_audio_is_not_kept_for_long():
    service = VartaloopSTTService(api_key="k")
    service._sample_rate = RATE
    for _ in range(1000):
        service._keep(_pcm(20))
    assert len(service._open_audio) == len(_pcm(12_000))
    assert service._open_from_ms == pytest.approx(8_000)

    service._user_speaking = True
    for _ in range(1000):
        service._keep(_pcm(20))
    assert len(service._open_audio) == len(_pcm(30_000))


@pytest.mark.asyncio
async def test_expect_changes_without_a_new_connection():
    fake = _FakeVartaloop()
    delta = VartaloopSTTService.Settings(expect="amount")
    async with _serve(fake) as url:
        await _run(
            _service(url),
            [_audio(), SleepFrame(0.05), STTUpdateSettingsFrame(delta=delta), SleepFrame(0.1)],
        )

    (connection,) = fake.connections
    assert connection.controls == [{"type": "expect", "expect": "amount"}, {"type": "end"}]


@pytest.mark.asyncio
async def test_a_new_language_waits_for_the_end_of_the_turn():
    fake = _FakeVartaloop(texts=["नमस्ते।"])
    delta = VartaloopSTTService.Settings(language=Language.EN)
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [
                _started(),
                _audio(value=1),
                STTUpdateSettingsFrame(delta=delta),
                SleepFrame(0.1),
                _audio(value=2),
                _stopped(),
                SleepFrame(0.1),
                UserStoppedSpeakingFrame(),
                _audio(value=3),
                SleepFrame(0.1),
            ],
        )

    first, second = fake.connections
    assert (first.query["language"], second.query["language"]) == ("hi", "en")
    assert first.audio == _pcm(20, 1) + _pcm(20, 2)
    assert second.audio == _pcm(20, 3)
    assert _texts(down) == ["नमस्ते।"]


@pytest.mark.asyncio
async def test_audio_that_arrives_while_the_language_changes_is_not_lost():
    fake = _FakeVartaloop()
    frames = []
    for i in range(1, 21):
        frames += [_audio(value=i), SleepFrame(0.005)]
    delta = STTUpdateSettingsFrame(delta=VartaloopSTTService.Settings(script="roman"))
    async with _serve(fake) as url:
        await _run(_service(url), [*frames[:20], delta, *frames[20:], SleepFrame(0.1)])

    first, second = fake.connections
    assert second.query["script"] == "roman"
    # nothing was finalized, so the new connection hears everything from the start
    assert second.audio == b"".join(_pcm(20, i) for i in range(1, 21))
    assert second.audio.startswith(first.audio)


@pytest.mark.asyncio
async def test_what_happens_during_a_handshake_reaches_the_server_in_order():
    """The user speaks and stops while a new connection is opened."""
    fake = _FakeVartaloop(texts=["हाँ।"], handshake_s=0.2)
    delta = VartaloopSTTService.Settings(script="roman")
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url, settings={"expect": "date"}),
            [
                STTUpdateSettingsFrame(delta=delta),
                SleepFrame(0.05),
                _started(),
                _audio(value=1),
                _audio(value=2),
                _stopped(),
                SleepFrame(0.3),
                _audio(value=3),
                SleepFrame(0.05),
            ],
        )

    assert fake.connections[-1].messages == [
        _pcm(20, 1) + _pcm(20, 2),
        {"type": "expect", "expect": "date"},
        {"type": "finalize"},
        _pcm(20, 3),
        {"type": "end"},
    ]
    assert [(f.text, f.finalized) for f in down if type(f) is TranscriptionFrame] == [("हाँ।", True)]


@pytest.mark.asyncio
async def test_a_wrong_setting_changes_nothing():
    with pytest.raises(ValueError, match="script must be one of native, roman, deva"):
        VartaloopSTTService(api_key="k", settings=VartaloopSTTService.Settings(script="latin"))
    with pytest.raises(ValueError, match="endpointing_ms must be 0"):
        VartaloopSTTService(api_key="k", settings=VartaloopSTTService.Settings(endpointing_ms=-1))

    fake = _FakeVartaloop()
    service = None
    async with _serve(fake) as url:
        service = _service(url)
        delta = VartaloopSTTService.Settings(language=Language.EN, expect="phone")
        _, up = await _run(service, [STTUpdateSettingsFrame(delta=delta), SleepFrame(0.1)])

    assert len(fake.connections) == 1
    assert (service._settings.language, service._settings.expect) == ("hi", "free")
    assert any("expect must be one of" in f.error for f in up if isinstance(f, ErrorFrame))
    assert service.is_usable


@pytest.mark.asyncio
async def test_the_last_words_are_transcribed_when_the_session_ends():
    fake = _FakeVartaloop(texts=["बस इतना ही।"])
    async with _serve(fake) as url:
        down, up = await _run(_service(url), [_started(), _audio(), SleepFrame(0.05)])

    assert _texts(down) == ["बस इतना ही।"]
    assert fake.connections[0].controls == [{"type": "end"}]
    assert len(fake.connections) == 1
    assert not [f for f in up if isinstance(f, ErrorFrame)]


@pytest.mark.asyncio
async def test_muting_ends_the_open_utterance():
    """No audio follows that could end it, and its text would come only after unmuting."""
    fake = _FakeVartaloop(texts=["एक"])
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url),
            [
                _audio(value=1),
                SleepFrame(0.05),
                STTMuteFrame(mute=True),
                SleepFrame(0.1),
                _audio(value=2),
                STTMuteFrame(mute=False),
                SleepFrame(0.1),
                _audio(value=3),
                SleepFrame(0.1),
            ],
        )

    (connection,) = fake.connections
    assert connection.audio == _pcm(20, 1) + _pcm(20, 3)
    assert connection.controls == [{"type": "finalize"}, {"type": "end"}]
    assert _texts(down) == ["एक"]


@pytest.mark.asyncio
async def test_a_refused_key_is_reported_once_and_not_retried():
    fake = _FakeVartaloop(refuse=dict.fromkeys(range(9), (401, '{"error": "wrong x-api-key"}')))
    async with _serve(fake) as url:
        service = _service(url)
        errors = []
        service.add_event_handler("on_connection_error", lambda _, error: errors.append(error))
        await _run(service, [_audio(), SleepFrame(0.3), _audio(), SleepFrame(0.1)])

    assert not service.is_usable
    assert fake.handshakes == 1
    assert "speech-to-text may need a key of its own" in errors[0]


@pytest.mark.asyncio
async def test_a_refused_setting_is_reported_in_the_servers_words():
    fake = _FakeVartaloop(refuse={0: (400, '{"error": "language must be hi, en or auto"}')})
    async with _serve(fake) as url:
        service = _service(url)
        errors = []
        service.add_event_handler("on_connection_error", lambda _, error: errors.append(error))
        await _run(service, [SleepFrame(0.1)])

    assert errors == ["Error connecting to Vartaloop: language must be hi, en or auto (400)"]
    assert not service.is_usable


@pytest.mark.asyncio
async def test_a_full_server_is_tried_again():
    fake = _FakeVartaloop(texts=["हाँ।"], refuse={0: (503, '{"error": "every stream is taken"}')})
    async with _serve(fake) as url:
        service = _service(url)
        down, _ = await _run(
            service, [_started(), _audio(), SleepFrame(0.2), _stopped(), SleepFrame(0.1)]
        )

    assert fake.handshakes == 2
    assert fake.connections[0].audio == _pcm(20)
    assert _texts(down) == ["हाँ।"]
    assert service.is_usable


@pytest.mark.asyncio
@pytest.mark.parametrize(("status", "usable"), [(400, False), (503, True)])
async def test_an_error_from_the_server(status, usable):
    async def fail(index, connection, websocket, message):
        if index == 0 and isinstance(message, bytes):
            await websocket.send(json.dumps({"type": "error", "status": status, "error": "no"}))
            await websocket.close(1008 if status < 500 else 1011)

    fake = _FakeVartaloop(script=fail)
    async with _serve(fake) as url:
        service = _service(url)
        _, up = await _run(service, [_audio(), SleepFrame(0.3)])

    assert service.is_usable is usable
    assert fake.handshakes == (2 if usable else 1)
    errors = [f.error for f in up if isinstance(f, ErrorFrame)]
    assert ("Vartaloop error (400): no" in errors) is not usable


@pytest.mark.asyncio
async def test_a_service_made_usable_again_connects_again():
    fake = _FakeVartaloop(refuse={0: (401, "{}")})
    async with _serve(fake) as url:
        service = _service(url)

        async def restore():
            await asyncio.sleep(0.2)
            assert not service.is_usable
            await service.set_usable(True)

        restoring = asyncio.create_task(restore())
        await _run(service, [SleepFrame(0.3), _audio(), _audio(), SleepFrame(0.1)])
        await restoring

    assert fake.handshakes == 2
    assert fake.connections[0].audio == _pcm(20) * 2


@pytest.mark.asyncio
@pytest.mark.parametrize(
    ("spoken", "language"), [("मेरा order", Language.HI), ("my order", Language.EN)]
)
async def test_the_language_heard_with_auto(spoken, language):
    fake = _FakeVartaloop(texts=[spoken])
    async with _serve(fake) as url:
        down, _ = await _run(
            _service(url, settings={"language": "auto"}),
            [_started(), _audio(), _stopped(), SleepFrame(0.1)],
        )

    assert fake.connections[0].query["language"] == "auto"
    assert [f.language for f in down if type(f) is TranscriptionFrame] == [language]


@pytest.mark.asyncio
async def test_phone_audio_goes_out_at_8_khz_and_an_odd_rate_is_resampled():
    for rate, sent in ((8000, 8000), (24000, 24000), (20000, 16000)):
        fake = _FakeVartaloop()
        async with _serve(fake) as url:
            await run_test(
                _service(url),
                frames_to_send=[_audio(rate=rate) for _ in range(10)] + [SleepFrame(0.1)],
                pipeline_params=PipelineParams(audio_in_sample_rate=rate),
            )
        assert fake.connections[0].query["format"] == f"audio/l16;rate={sent}"
        if rate == sent:
            assert fake.connections[0].ms == 200


def test_the_key_comes_from_the_environment(monkeypatch):
    monkeypatch.delenv("VARTALOOP_STT_API_KEY", raising=False)
    monkeypatch.delenv("VARTALOOP_API_KEY", raising=False)
    with pytest.raises(ValueError, match="VARTALOOP_STT_API_KEY or VARTALOOP_API_KEY"):
        VartaloopSTTService()
    monkeypatch.setenv("VARTALOOP_API_KEY", "account")
    assert VartaloopSTTService()._api_key == "account"
    monkeypatch.setenv("VARTALOOP_STT_API_KEY", "speech")
    assert VartaloopSTTService()._api_key == "speech"
