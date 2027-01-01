#
# Copyright (c) 2027, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Vartaloop speech-to-text service.

One WebSocket (``WS /v1/stt/stream``) per session: audio goes in as it comes from the transport,
interim transcripts come back while the user speaks and a final transcript at every pause.
"""

import asyncio
import json
import os
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any
from urllib.parse import urlencode

from loguru import logger
from pipecat.frames.frames import (
    EndFrame,
    Frame,
    InterimTranscriptionFrame,
    STTMuteFrame,
    TranscriptionFrame,
    VADUserStartedSpeakingFrame,
    VADUserStoppedSpeakingFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.services.settings import STTSettings
from pipecat.services.stt_service import WebsocketSTTService
from pipecat.transcriptions.language import Language
from pipecat.utils.time import time_now_iso8601
from pipecat.utils.tracing.service_decorators import traced_stt
from pipecat.utils.types import NOT_GIVEN, NotGiven
from websockets.exceptions import ConnectionClosed, InvalidStatus
from websockets.protocol import State

VARTALOOP_STT_WS_URL = "wss://api.vartaloop.ai/v1/stt/stream"
VARTALOOP_STT_MODEL = "vartaloop-stt"
# Speech-to-text is in alpha and has keys of its own; the account's key is the fallback.
VARTALOOP_STT_API_KEY_ENVS = ("VARTALOOP_STT_API_KEY", "VARTALOOP_API_KEY")
# Seconds from the end of speech to the final transcript, in 99 of 100 utterances. Pipecat waits
# this long only for a transcript that the service did not confirm.
VARTALOOP_TTFS_P99 = 0.35

LANGUAGES = ("hi", "en", "auto")
SCRIPTS = ("native", "roman", "deva")
EXPECTS = ("free", "digits", "amount", "date", "time")
# The server resamples these itself. Doing it here would hold back the newest audio.
SAMPLE_RATES = (8000, 11025, 12000, 16000, 22050, 24000, 32000, 44100, 48000)

# A dead connection is noticed after two of these at most.
_PING_S = 5.0
# The most audio kept to be sent again if the connection breaks: all of it while the user speaks,
# otherwise a little more than it takes to notice that the connection is dead.
_REPLAY_SPEECH_S = 30.0
_REPLAY_QUIET_S = 2 * _PING_S + 2.0
# More than the audio kept at 16 kHz.
_WRITE_LIMIT = 2**20
# How long the end of a session waits for the transcript of the last words.
_LAST_WORDS_S = 1.0


@dataclass
class VartaloopSTTSettings(STTSettings):
    """Settings for VartaloopSTTService.

    ``expect`` applies at once. Any other change opens a new connection, at the end of the turn
    if the user is speaking.

    Parameters:
        model: Kept for metrics; there is one model.
        language: ``Language.HI`` (default) for Hindi and Hinglish, English words included,
            ``Language.EN`` for English, ``"auto"`` for callers who may speak either. A region
            (``Language.HI_IN``) makes no difference.
        script: How a transcript is written: ``native`` (default, Hindi in Devanagari and
            English in Latin letters), ``roman`` or ``deva``.
        endpointing_ms: The pause after which the server ends an utterance by itself. With the
            default, 160, the text is ready by the time the VAD reports the end of speech. 0
            leaves it to the VAD.
        expect: What the user is asked for, which decides how numbers are written: ``digits``
            (phone numbers, codes), ``amount``, ``date``, ``time`` or ``free`` (default).
        verbatim: Keep numbers as words.
    """

    script: str | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    endpointing_ms: int | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    expect: str | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    verbatim: bool | NotGiven = field(default_factory=lambda: NOT_GIVEN)


def _check(settings: VartaloopSTTSettings):
    if settings.script not in SCRIPTS:
        raise ValueError(f"script must be one of {', '.join(SCRIPTS)}")
    if settings.expect not in EXPECTS:
        raise ValueError(f"expect must be one of {', '.join(EXPECTS)}")
    if not isinstance(settings.endpointing_ms, int) or settings.endpointing_ms < 0:
        raise ValueError("endpointing_ms must be 0 (off) or more")


class VartaloopSTTService(WebsocketSTTService):
    """Speech-to-text over Vartaloop's WebSocket API (``WS /v1/stt/stream``).

    The server ends an utterance by itself after ``endpointing_ms`` of silence. When the VAD
    reports the end of speech the service asks for whatever is still open, and the answer marks
    the transcript as finalized, so Pipecat's turn strategies have nothing to wait for.

    Nothing is lost when the connection breaks or is replaced: the audio that no final transcript
    has covered yet is sent again on the next one.

    Event handlers: ``on_connected``, ``on_disconnected`` and ``on_connection_error``.
    """

    Settings = VartaloopSTTSettings
    _settings: Settings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        url: str = VARTALOOP_STT_WS_URL,
        sample_rate: int | None = None,
        settings: Settings | None = None,
        ttfs_p99_latency: float | None = VARTALOOP_TTFS_P99,
        **kwargs,
    ):
        """Initialize the Vartaloop STT service.

        Args:
            api_key: Vartaloop API key. Read from ``VARTALOOP_STT_API_KEY``, then from
                ``VARTALOOP_API_KEY``, when not given.
            url: The WebSocket endpoint.
            sample_rate: Input sample rate. The pipeline's when not given.
            settings: Runtime-updatable settings. Defaults to Hindi and Hinglish in native script.
            ttfs_p99_latency: 99th percentile, in seconds, from the end of speech to the final
                transcript. Override it with a value measured where you deploy.
            **kwargs: Additional arguments passed to the parent class.
        """
        default_settings = self.Settings(
            model=VARTALOOP_STT_MODEL,
            language=Language.HI,
            script="native",
            endpointing_ms=160,
            expect="free",
            verbatim=False,
        )
        if settings is not None:
            default_settings.apply_update(settings)
        _check(default_settings)

        super().__init__(
            sample_rate=sample_rate,
            settings=default_settings,
            ttfs_p99_latency=ttfs_p99_latency,
            **kwargs,
        )

        key = api_key or next(
            (value for name in VARTALOOP_STT_API_KEY_ENVS if (value := os.environ.get(name))), None
        )
        if not key:
            raise ValueError(
                "Vartaloop API key is required: pass api_key= or set "
                f"{' or '.join(VARTALOOP_STT_API_KEY_ENVS)}"
            )
        self._api_key = key
        self._url = url

        self._receive_task: asyncio.Task | None = None
        # The server is in the middle of an utterance.
        self._in_utterance = False
        # Audio that no final transcript covers, and where it starts on the connection's clock,
        # which counts from the connection's first audio.
        self._open_audio = bytearray()
        self._open_from_ms = 0.0
        # Up to where the transcript was asked for, while the answer is awaited.
        self._finalize_at_ms: float | None = None

    def can_generate_metrics(self) -> bool:
        """Check if this service can generate metrics.

        Returns:
            True: the time from the end of speech to the final transcript, and the audio seconds.
        """
        return True

    @property
    def send_sample_rate(self) -> int:
        """The rate the audio is sent at: the pipeline's, unless the server does not take it."""
        return self.sample_rate if self.sample_rate in SAMPLE_RATES else 16000

    def language_to_service_language(self, language: Language) -> str | None:
        """Convert a language to the server's name for it, which has no region.

        Args:
            language: The language to convert.

        Returns:
            ``hi`` or ``en``, or the base code of a language Vartaloop may not recognize.
        """
        code = str(language).split("-")[0].lower()
        if code not in LANGUAGES:
            # the server does not refuse it, and may answer with empty transcripts
            logger.warning(
                f"{self}: Vartaloop may not recognize {language}, only {', '.join(LANGUAGES)}"
            )
        return code

    async def setup(self, setup: FrameProcessorSetup):
        """Set up the service and connect.

        Args:
            setup: Configuration object containing setup parameters.
        """
        await super().setup(setup)
        await self._connect()

    async def stop(self, frame: EndFrame):
        """Wait for the transcript of the last words, then disconnect.

        Args:
            frame: The end frame.
        """
        if self._receive_task and self._is_connected():
            # the server answers with the last transcript and closes, which is no failure
            self._disconnecting = True
            await self._send(json.dumps({"type": "end"}))
            await asyncio.wait([self._receive_task], timeout=_LAST_WORDS_S)
        await super().stop(frame)

    async def process_frame(self, frame: Frame, direction: FrameDirection):
        """Process frames, and ask for the transcript when the user stops speaking.

        Args:
            frame: The frame to process.
            direction: The direction of frame processing.
        """
        await super().process_frame(frame, direction)

        if isinstance(frame, VADUserStartedSpeakingFrame):
            # the user went on: a new connection must not ask again, in the middle of a word
            self._finalize_at_ms = None
        elif isinstance(frame, VADUserStoppedSpeakingFrame):
            self.request_finalize()
            await self._finalize()
        elif isinstance(frame, STTMuteFrame) and frame.mute:
            # no audio follows that could end the utterance
            await self._finalize()

    async def run_stt(self, audio: bytes) -> AsyncGenerator[Frame | None, None]:
        """Send audio to Vartaloop; the transcripts arrive on the receive loop.

        Args:
            audio: Raw 16-bit mono PCM.

        Yields:
            None.
        """
        if self._receive_task and self._receive_task.done():
            # the service had given up, and the application made it usable again
            await self._connect()
        # kept before it is sent, so that nothing is lost if the connection ends here
        self._keep(audio)
        await self._send(audio)
        yield None

    async def _update_settings(self, delta: STTSettings) -> dict[str, Any]:
        """Apply a settings delta. A value that is not allowed changes nothing.

        Args:
            delta: The settings to change.

        Returns:
            Dict mapping changed field names to their previous values.
        """
        settings = self._settings.copy()
        settings.apply_update(delta)
        _check(settings)

        changed = await super()._update_settings(delta)
        if "expect" in changed:
            await self._send(self._expect_message())
        if changed.keys() - {"expect", "model"}:
            await self._request_reconnect()
        return changed

    async def _do_reconnect(self):
        """Replace the connection."""
        # run_stt keeps the audio that arrives meanwhile, so the base class need not hold it back
        self._reconnecting = False
        await super()._do_reconnect()

    async def _connect(self):
        """Connect and start the receive task, which also retries a connection that failed."""
        await super()._connect()
        await self._connect_websocket()
        if not self._receive_task or self._receive_task.done():
            self._receive_task = self.create_task(self._receive_task_handler(self._report_error))

    async def _disconnect(self):
        """Stop the receive task and close the connection."""
        await super()._disconnect()
        # cleared first, or the audio that arrives meanwhile would connect again
        task, self._receive_task = self._receive_task, None
        if task:
            await self.cancel_task(task)
        await self._disconnect_websocket()

    async def _connect_websocket(self):
        """Connect, and send again the audio that no final transcript has covered yet."""
        if self._is_connected():
            return
        try:
            logger.debug("Connecting to Vartaloop")
            websocket = await self._websocket_connect(
                f"{self._url}?{urlencode(self._query())}",
                additional_headers={"Authorization": f"Bearer {self._api_key}"},
                compression=None,
                ping_interval=_PING_S,
                ping_timeout=_PING_S,
                # a network that stalls is for the pings to notice: waiting for it here would hold
                # up every frame behind this one, and with them the VAD
                write_limit=_WRITE_LIMIT,
            )
            # run_stt sends from here on, so the older audio has to leave before anything waits
            self._websocket = websocket
            self._in_utterance = False
            self._open_from_ms = 0.0
            if self._open_audio:
                await websocket.send(bytes(self._open_audio))
            if self._settings.expect != "free":
                await websocket.send(self._expect_message())
            if self._finalize_at_ms is not None:
                await self._finalize()
            await self._call_event_handler("on_connected")
        except Exception as e:
            self._websocket = None
            message = f"Error connecting to Vartaloop: {_reason(e)}"
            await self.push_error(error_msg=message, exception=e)
            await self._call_event_handler("on_connection_error", message)

    async def _disconnect_websocket(self):
        """Close the connection."""
        try:
            if self._websocket:
                logger.debug("Disconnecting from Vartaloop")
                await self._websocket.close()
        except Exception as e:
            await self.push_error(error_msg=f"Error disconnecting: {e}", exception=e)
        finally:
            self._websocket = None
            await self._call_event_handler("on_disconnected")

    def _query(self) -> dict[str, str]:
        """The settings that are fixed for a connection."""
        settings = self._settings
        query = {
            "format": f"audio/l16;rate={self.send_sample_rate}",
            "language": str(settings.language or "auto"),
            "script": str(settings.script),
        }
        if settings.endpointing_ms:
            query["endpointing"] = str(settings.endpointing_ms)
        if settings.verbatim:
            query["verbatim"] = "true"
        return query

    def _expect_message(self) -> str:
        return json.dumps({"type": "expect", "expect": self._settings.expect})

    def _is_connected(self) -> bool:
        return self._websocket is not None and self._websocket.state is State.OPEN

    async def _send(self, message: str | bytes):
        """Send a message, or leave it to the next connection, which catches up by itself."""
        if self._websocket is not None and self._is_connected():
            try:
                await self._websocket.send(message)
            except ConnectionClosed as e:
                logger.debug(f"{self}: the connection closed while sending: {e}")

    async def _finalize(self):
        """Ask for the transcript of everything heard so far."""
        self._finalize_at_ms = self._open_from_ms + self._duration_ms(len(self._open_audio))
        await self._send(json.dumps({"type": "finalize"}))

    async def _receive_messages(self):
        """Process the server's messages until the connection closes."""
        if self._websocket is None:
            raise ConnectionError("not connected")
        async for message in self._websocket:
            await self._on_event(json.loads(message))

    async def _on_event(self, event: dict[str, Any]):
        kind = event.get("type")
        if kind == "speech_started":
            self._in_utterance = True
        elif kind == "partial" and event["text"]:
            self._in_utterance = True
            await self._push_transcript(InterimTranscriptionFrame, event)
        elif kind == "final":
            await self._on_final(event)
        elif kind == "error":
            await self._on_error(event)

    async def _on_final(self, event: dict[str, Any]):
        self._in_utterance = False
        end_ms = event["end_ms"]
        self._forget(int((end_ms - self._open_from_ms) / 1000 * self.send_sample_rate) * 2)

        # An answer says how far it reaches, which tells it from a late one to an earlier question.
        asked = self._finalize_at_ms
        if event.get("from_finalize") and asked is not None and end_ms > asked - 5:
            self._finalize_at_ms = None
            self.confirm_finalize()

        if event["text"]:
            await self.emit_stt_usage_metrics()
            await self._push_transcript(TranscriptionFrame, event)
        else:
            # the text came before the question, when the pause ended the utterance
            await self._push_transcription_finalized()

    async def _on_error(self, event: dict[str, Any]):
        status = int(event.get("status") or 500)
        message = f"Vartaloop error ({status}): {event.get('error')}"
        if status < 500:
            # the next connection would be refused the same way
            await self.push_error(error_msg=message, force_treat_as_permanent=True)
        else:
            # the server closes the connection, and the receive loop opens the next one
            logger.warning(f"{self}: {message}")

    async def _push_transcript(
        self, frame: type[TranscriptionFrame] | type[InterimTranscriptionFrame], event: dict
    ):
        text, language = event["text"], self._spoken_language(event)
        await self.push_frame(
            frame(text, self._user_id, time_now_iso8601(), language, result=event)
        )
        await self._handle_transcription(text, frame is TranscriptionFrame, language)

    @traced_stt
    async def _handle_transcription(
        self, transcript: str, is_final: bool, language: Language | None = None
    ):
        """Handle a transcription result with tracing."""

    def _spoken_language(self, event: dict[str, Any]) -> Language | None:
        language = self._settings.language
        if language in (None, "auto"):
            # the server does not name the language it heard; it writes Hindi in Devanagari
            spoken = event.get("spoken") or ""
            hindi = not spoken or any("\u0900" <= c <= "\u097f" for c in spoken)
            return Language.HI if hindi else Language.EN
        try:
            return Language(language)
        except ValueError:
            return None

    def _duration_ms(self, size: int) -> float:
        return size / 2 / self.send_sample_rate * 1000

    def _keep(self, audio: bytes):
        """Remember audio until a final transcript covers it."""
        self._open_audio += audio
        speech = self._in_utterance or self._user_speaking
        most = int((_REPLAY_SPEECH_S if speech else _REPLAY_QUIET_S) * self.send_sample_rate) * 2
        self._forget(len(self._open_audio) - most)

    def _forget(self, size: int):
        size = min(size, len(self._open_audio))
        if size > 0:
            del self._open_audio[:size]
            self._open_from_ms += self._duration_ms(size)


def _reason(error: Exception) -> str:
    """Why a connection failed, in the server's words where it gave some."""
    if not isinstance(error, InvalidStatus):
        return str(error) or type(error).__name__
    status = error.response.status_code
    if status == 401:
        return "the API key was refused (speech-to-text may need a key of its own)"
    try:
        return f"{json.loads(error.response.body)['error']} ({status})"
    except (ValueError, TypeError, KeyError):
        return str(error)
