#
# Copyright (c) 2026, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Vartaloop text-to-speech service implementations.

Vartaloop (https://vartaloop.ai) is a Hinglish and Indian-language TTS API. This module
provides a WebSocket service for conversational use and an HTTP service for simpler
pipelines. Both deliver 16-bit PCM, 24 kHz, mono, streamed from the first decoded frame.
"""

import asyncio
import json
import os
import uuid
from collections.abc import AsyncGenerator
from dataclasses import dataclass, field
from typing import Any, ClassVar

import aiohttp
from loguru import logger
from pipecat.adapters.tts.base_expression_adapter import BaseExpressionAdapter
from pipecat.frames.frames import (
    AggregatedTextFrame,
    ErrorFrame,
    Frame,
    TTSAudioRawFrame,
    TTSStartedFrame,
    TTSStoppedFrame,
)
from pipecat.processors.frame_processor import FrameDirection, FrameProcessorSetup
from pipecat.services.settings import TTSSettings
from pipecat.services.tts_service import TTSService, WebsocketTTSService
from pipecat.transcriptions.language import Language
from pipecat.utils.text.skip_tags_aggregator import SkipTagsAggregator
from pipecat.utils.tracing.service_decorators import traced_tts
from pipecat.utils.types import NOT_GIVEN, NotGiven, is_given
from websockets.protocol import State

from . import _tags
from ._aggregator import HesitationAggregator
from .expression import VartaloopExpressionAdapter

VARTALOOP_API_KEY_ENV = "VARTALOOP_API_KEY"
_LEGACY_API_KEY_ENV = "VARTALAAP_API_KEY"  # the product's earlier name, still honoured
VARTALOOP_BASE_URL = "https://api.vartaloop.ai"
VARTALOOP_WS_URL = "wss://api.vartaloop.ai/v1/tts/stream"
VARTALOOP_SAMPLE_RATE = 24000
VARTALOOP_DEFAULT_MODEL = "narad"
VARTALOOP_DEFAULT_VOICE = "saanvi"


@dataclass
class VartaloopTTSSettings(TTSSettings):
    """Settings for VartaloopTTSService and VartaloopHttpTTSService.

    Every field travels in the body of each utterance, so a runtime update applies
    from the next sentence on without reconnecting.

    Parameters:
        model: The model family; ``narad`` is the current one. Kept for metrics and
            future routing, the server picks the model from the voice.
        voice: Voice id (``saanvi``, ``sahil``, …; ``GET /v1/voices`` lists them). The voice
            decides the language and the model. Voices starting ``hx6_`` (Hinglish v6
            Expressive, e.g. ``hx6_bela``) and ``x_`` (English (US) Expressive, e.g.
            ``x_becca``) take mood, sound and pause tags in the text: ``<happy> … </happy>``,
            ``<laughs>``, ``<pause>``. ``hx_`` voices are Hinglish v5, which v6 replaces.
        language: Not used: the voice decides the language. Always ``None``.
        expression: Delivery of the voice: ``neutral`` (default, sends nothing), ``excited``,
            ``sad`` or ``whisper``. A voice without that expression plays neutral. On an
            expressive voice it is a mood tag around every sentence that has none of its own,
            and any mood is accepted (``friendly``, ``soothing``, …).
        digits: How digits are read in Hinglish text: ``auto`` (default), ``hi`` (Hindi
            number words), ``mixed`` (codes and phones in English digit names, amounts in
            Hindi) or ``en`` (English number words with Indian grouping).
        speed: Speaking pace, 0.5 to 2.0, pitch preserved. ``None`` plays the voice's pace.
        temperature: Sampling noise, 0 to 2 (server default 0.3).
        seed: Fixed sampling seed for reproducible audio.
        postfx: The server's output chain (loudness to -16 LUFS, high-pass, limiter).
            ``None`` keeps the server default (on).
        profile: ``default`` or ``telephony`` (shaped for 8 kHz mu-law delivery).
        roman_hindi: ``auto`` (server default) reads typed Roman Hindi ("aapka order kal
            aayega") as Hindi; ``off`` reads Latin words as written.
        raw: Skip the server's text normaliser; the text is already normalised.
        extra: Any other field of the API's request, such as ``{"pitch": -1}`` or
            ``{"dictionary_id": "…"}``.
    """

    expression: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    digits: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    speed: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    temperature: float | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    seed: int | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    postfx: bool | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    profile: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    roman_hindi: str | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)
    raw: bool | None | NotGiven = field(default_factory=lambda: NOT_GIVEN)

    _aliases: ClassVar[dict[str, str]] = {
        "voice_id": "voice",
        "style": "expression",
        "pace": "speed",
    }


def _default_settings() -> VartaloopTTSSettings:
    return VartaloopTTSSettings(
        model=VARTALOOP_DEFAULT_MODEL,
        voice=VARTALOOP_DEFAULT_VOICE,
        language=None,
        expression="neutral",
        digits="auto",
        speed=None,
        temperature=None,
        seed=None,
        postfx=None,
        profile=None,
        roman_hindi=None,
        raw=False,
    )


def _resolve_api_key(api_key: str | None) -> str:
    key = api_key or os.environ.get(VARTALOOP_API_KEY_ENV) or os.environ.get(_LEGACY_API_KEY_ENV)
    if not key:
        raise ValueError(
            f"Vartaloop API key is required: pass api_key= or set {VARTALOOP_API_KEY_ENV}"
        )
    return key


def _utterance_body(
    settings: VartaloopTTSSettings, *, text: str, request_id: str
) -> dict[str, Any]:
    """The JSON of one utterance, shared by the WebSocket and the HTTP service.

    Only values that differ from the server's defaults are sent, so the server's own
    default keeps applying to anything left unset.
    """
    body: dict[str, Any] = {
        **settings.extra,
        "text": text,
        "voice": settings.voice,
        "format": "pcm16",
        "request_id": request_id,
    }
    if (
        is_given(settings.expression)
        and settings.expression not in (None, "neutral")
        and not _tags.is_expressive(str(settings.voice))
    ):
        # the expressive voices take their direction as tags in the text, never as `style`
        body["style"] = settings.expression
    if is_given(settings.digits) and settings.digits is not None:
        body["digits"] = settings.digits
    if is_given(settings.speed) and settings.speed is not None:
        body["speed"] = settings.speed
    if is_given(settings.temperature) and settings.temperature is not None:
        body["temperature"] = settings.temperature
    if is_given(settings.seed) and settings.seed is not None:
        body["seed"] = settings.seed
    if is_given(settings.postfx) and settings.postfx is not None:
        body["postfx"] = settings.postfx
    if is_given(settings.profile) and settings.profile not in (None, "default"):
        body["profile"] = settings.profile
    if is_given(settings.roman_hindi) and settings.roman_hindi not in (None, "auto"):
        body["roman_hindi"] = settings.roman_hindi
    if is_given(settings.raw) and settings.raw:
        body["raw"] = True
    return body


def _prepare_text(settings: VartaloopTTSSettings, text: str, carry: _tags.TagCarry) -> str | None:
    """The text to send for one sentence, or ``None`` when there is nothing to say.

    On an expressive voice a mood left open by an earlier sentence of the turn is reopened,
    ``expression`` becomes a mood around a sentence without one, and a sentence of only
    closing tags is not sent (the server refuses it). On the other voices the tags are
    removed, since they would be read out as words.
    """
    if not _tags.is_expressive(str(settings.voice)):
        return _tags.strip_tags(text) or None
    expression = settings.expression if is_given(settings.expression) else None
    return carry.prepare(text, expression=_tags.expression_mood(expression))


class _ExpressiveMixin:
    """What both services share for the expressive voices: the expression adapter, the tags
    carried across the sentences of each turn, and hesitations that stay in one piece."""

    _settings: VartaloopTTSSettings
    _english_adapter = VartaloopExpressionAdapter()
    _hinglish_adapter = VartaloopExpressionAdapter(hinglish=True)

    # the carry of each turn (context) still being spoken
    _tag_carries: dict[str, _tags.TagCarry]

    async def setup(self, setup: FrameProcessorSetup):
        """Set up the service.

        Args:
            setup: Configuration object containing setup parameters.
        """
        await super().setup(setup)
        # the base class may just have replaced its aggregator, for expressive conversation
        aggregator = self._text_aggregator
        self._text_aggregator = HesitationAggregator(
            aggregator.tags if isinstance(aggregator, SkipTagsAggregator) else [],
            hesitates=lambda: _tags.hesitates(str(self._settings.voice)),
            aggregation_type=aggregator.aggregation_type,
            language=aggregator.language,
        )

    async def push_frame(self, frame: Frame, direction: FrameDirection = FrameDirection.DOWNSTREAM):
        """Push a frame, and take the tags out of the text a client is shown.

        The context gets ``raw_text``, with the tags as the LLM wrote them.

        Args:
            frame: The frame to push.
            direction: The direction to push it in.
        """
        if isinstance(frame, AggregatedTextFrame) and frame.raw_text:
            frame.text = _tags.strip_tags(frame.text)
        await super().push_frame(frame, direction)

    def _carry(self, context_id: str) -> _tags.TagCarry:
        if not hasattr(self, "_tag_carries"):
            self._tag_carries = {}
        # one request per sentence: a sentence of only sounds is sent as it is
        return self._tag_carries.setdefault(context_id, _tags.TagCarry(hold_sounds=False))

    def _drop_carry(self, context_id: str | None):
        if context_id is not None and hasattr(self, "_tag_carries"):
            self._tag_carries.pop(context_id, None)

    def _expression_adapter_for_voice(self, base: BaseExpressionAdapter) -> BaseExpressionAdapter:
        voice = str(self._settings.voice)
        if not _tags.is_expressive(voice):
            return base
        return self._hinglish_adapter if _tags.is_hinglish(voice) else self._english_adapter


class VartaloopTTSService(_ExpressiveMixin, WebsocketTTSService):
    """Text-to-speech over Vartaloop's WebSocket API (``WS /v1/tts/stream``).

    One connection per session. Every sentence of a turn is sent as its own utterance
    message with a ``request_id``; the server serves them in order on the connection and
    streams each one's audio back as binary frames, with ``start`` and ``end`` events
    around it, so the next sentence is being synthesised while the current one plays.
    Audio frames are tagged with the turn's context id from those events, so an
    interrupted turn's leftover audio is dropped rather than played.

    The server stops speaking when the connection ends, so an interruption with utterances
    still in flight drops the connection and has the next one opened in the background.
    """

    Settings = VartaloopTTSSettings
    _settings: Settings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        url: str = VARTALOOP_WS_URL,
        sample_rate: int | None = None,
        settings: Settings | None = None,
        **kwargs,
    ):
        """Initialize the Vartaloop TTS service.

        Args:
            api_key: Vartaloop API key (``vt_live_…``). Read from ``VARTALOOP_API_KEY``
                when not given.
            url: The WebSocket endpoint.
            sample_rate: Output sample rate. The API produces 24 kHz; audio is resampled
                on the way out when the pipeline runs at another rate.
            settings: Runtime-updatable settings. Defaults to the ``saanvi`` voice, neutral
                expression and ``auto`` digits.
            **kwargs: Additional arguments passed to the parent class.
        """
        default_settings = _default_settings()
        if settings is not None:
            default_settings.apply_update(settings)

        super().__init__(
            sample_rate=sample_rate,
            settings=default_settings,
            **kwargs,
        )

        self._api_key = _resolve_api_key(api_key)
        self._url = url

        self._receive_task = None
        # opens the next connection after an interruption
        self._connect_task: asyncio.Task | None = None
        # whoever needs a connection while one is being opened waits for that one
        self._connect_lock = asyncio.Lock()
        # request_id -> context_id of every utterance sent and not yet ended, in order
        self._utterances: dict[str, str] = {}
        # the utterance whose binary audio is arriving: (request_id, context_id)
        self._current: tuple[str, str] | None = None
        # contexts whose turn has ended: closed once their last utterance ends
        self._closing: set[str] = set()

    def can_generate_metrics(self) -> bool:
        """Check if this service can generate processing metrics.

        Returns:
            True, as the service reports time to first byte.
        """
        return True

    def get_expression_adapter(self) -> BaseExpressionAdapter:
        """Vartaloop's mood, sound and pause tags on an expressive voice, otherwise none.

        Returns:
            The expression adapter for the current voice.
        """
        return self._expression_adapter_for_voice(super().get_expression_adapter())

    def language_to_service_language(self, language: Language) -> str | None:
        """The voice decides the language; there is no language parameter.

        Args:
            language: The language to convert.

        Returns:
            None.
        """
        return None

    async def setup(self, setup: FrameProcessorSetup):
        """Set up the service and connect.

        Args:
            setup: Configuration object containing setup parameters.
        """
        await super().setup(setup)
        await self._connect()

    async def _connect(self):
        """Establish the websocket connection and start the receive task."""
        await super()._connect()

        await self._connect_websocket()

        if self._websocket and not self._receive_task:
            self._receive_task = self.create_task(self._receive_task_handler(self._report_error))

    async def _disconnect(self):
        """Close the websocket connection and clean up tasks."""
        await super()._disconnect()

        if self._connect_task:
            await self.cancel_task(self._connect_task)
            self._connect_task = None
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None

        await self._disconnect_websocket()

    async def _replace_connection(self):
        """Stop the server and open the next connection, without waiting for either.

        The connection is dropped rather than closed: while it speaks the server does not read,
        so it would see a goodbye only after the last word of the sentence.
        """
        if self._receive_task:
            await self.cancel_task(self._receive_task)
            self._receive_task = None
        self._websocket = None
        await self._disconnect()
        self._connect_task = self.create_task(self._connect(), name="connect")

    async def _connect_websocket(self):
        """Connect to the Vartaloop websocket with the key on the handshake."""
        async with self._connect_lock:
            try:
                if self._websocket and self._websocket.state is State.OPEN:
                    return

                logger.debug("Connecting to Vartaloop")
                self._websocket = await self._websocket_connect(
                    self._url, additional_headers={"Authorization": f"Bearer {self._api_key}"}
                )
                # a new connection carries none of the old one's utterances
                self._utterances.clear()
                self._current = None
                await self._call_event_handler("on_connected")
            except Exception as e:
                await self.push_error(error_msg=f"Error connecting: {e}", exception=e)
                self._websocket = None
                await self._call_event_handler("on_connection_error", f"{e}")

    async def _disconnect_websocket(self):
        """Close the websocket connection and reset state."""
        try:
            await self.stop_all_metrics()
            if self._websocket:
                logger.debug("Disconnecting from Vartaloop")
                await self._websocket.close()
        except Exception as e:
            await self.push_error(error_msg=f"Error disconnecting: {e}", exception=e)
        finally:
            self._websocket = None
            self._utterances.clear()
            self._current = None
            await self._call_event_handler("on_disconnected")

    def _get_websocket(self):
        """Get the active websocket connection or raise."""
        if self._websocket:
            return self._websocket
        raise Exception("Websocket not connected")

    def _build_msg(self, text: str, request_id: str) -> dict[str, Any]:
        """Build the JSON message of one utterance from the current settings."""
        return _utterance_body(self._settings, text=text, request_id=request_id)

    async def flush_audio(self, context_id: str | None = None):
        """Mark the turn's context complete: it closes once its last utterance ends.

        Args:
            context_id: The context to close. Falls back to the active context.
        """
        ctx = context_id or self.get_active_audio_context_id()
        if not ctx:
            return
        self._drop_carry(ctx)
        self._closing.add(ctx)
        await self._maybe_close_context(ctx)

    async def _maybe_close_context(self, context_id: str):
        """Close a completed context once nothing of it is still in flight."""
        if context_id not in self._closing:
            return
        if any(c == context_id for c in self._utterances.values()):
            return
        if self._current and self._current[1] == context_id:
            return
        self._closing.discard(context_id)
        if self.audio_context_available(context_id):
            await self.append_to_audio_context(context_id, TTSStoppedFrame(context_id=context_id))
            await self.remove_audio_context(context_id)

    async def on_audio_context_interrupted(self, context_id: str):
        """Stop the server when an interruption leaves utterances in flight.

        The interruption reaches the transport only after this, and until then the bot goes on
        talking, so nothing here waits for the network.

        Args:
            context_id: The interrupted context.
        """
        self._closing.discard(context_id)
        self._drop_carry(context_id)
        await super().on_audio_context_interrupted(context_id)
        speaking = set(self._utterances.values())
        # speech that must not be interrupted would end with the connection; then the audio of the
        # interrupted reply is only dropped as it arrives
        protected = any(
            c in speaking and not x.interruptible for c, x in self._tts_contexts.items()
        )
        if context_id in speaking and not protected:
            await self._replace_connection()

    async def _receive_messages(self):
        """Process incoming websocket messages: JSON events and binary PCM frames."""
        async for message in self._get_websocket():
            if isinstance(message, bytes):
                if not self._current:
                    # audio of an utterance that is not ours (left over after a reconnect)
                    continue
                _, context_id = self._current
                if not self.audio_context_available(context_id):
                    continue
                audio = message
                if self.sample_rate != VARTALOOP_SAMPLE_RATE:
                    audio = await self._resampler.resample(
                        audio, VARTALOOP_SAMPLE_RATE, self.sample_rate
                    )
                frame = TTSAudioRawFrame(
                    audio=audio,
                    sample_rate=self.sample_rate,
                    num_channels=1,
                    context_id=context_id,
                )
                await self.append_to_audio_context(context_id, frame)
                continue

            try:
                msg = json.loads(message)
            except json.JSONDecodeError:
                logger.warning(f"{self} received a non-JSON text message")
                continue

            msg_type = msg.get("type")
            request_id = msg.get("request_id")

            if msg_type == "error":
                status = msg.get("status")
                error = msg.get("error", "unknown error")
                if request_id in self._utterances:
                    context_id = self._utterances.pop(request_id)
                    if self._current and self._current[0] == request_id:
                        self._current = None
                    await self.stop_all_metrics()
                    await self.push_error(error_msg=f"Vartaloop error ({status}): {error}")
                    await self._maybe_close_context(context_id)
                elif request_id is None:
                    # untagged: the server could not read our message at all
                    await self.push_error(error_msg=f"Vartaloop error ({status}): {error}")
                else:
                    # a late error of an utterance that is not ours (before a reconnect)
                    logger.debug(
                        f"{self} ignoring error of unknown utterance {request_id}: {error}"
                    )
                continue

            if request_id not in self._utterances:
                continue  # an event of an utterance that is not ours

            if msg_type == "start":
                self._current = (request_id, self._utterances[request_id])
            elif msg_type == "first_audio_ms":
                await self.stop_ttfb_metrics()
            elif msg_type == "end":
                context_id = self._utterances.pop(request_id)
                self._current = None
                await self._maybe_close_context(context_id)
            # chunk, chunk_end: progress only

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame | None, None]:
        """Send one utterance; its audio arrives on the receive loop.

        Args:
            text: The text to convert to speech.
            context_id: Unique identifier for this TTS context (the turn).

        Yields:
            Frame: TTSStartedFrame on the first utterance of a context, then None.
        """
        try:
            prepared = _prepare_text(self._settings, text, self._carry(context_id))
        except ValueError as e:
            yield ErrorFrame(error=f"Vartaloop: {e}")
            return
        if prepared is None:
            yield None
            return
        text = prepared
        try:
            if not self._websocket or self._websocket.state is State.CLOSED:
                await self._connect()

            try:
                if not self.audio_context_available(context_id):
                    await self.create_audio_context(context_id)
                    await self.start_ttfb_metrics()
                    yield TTSStartedFrame(context_id=context_id)

                request_id = uuid.uuid4().hex
                msg = self._build_msg(text=text, request_id=request_id)
                self._utterances[request_id] = context_id
                await self._get_websocket().send(json.dumps(msg))
                await self.start_tts_usage_metrics(text)
            except Exception as e:
                yield ErrorFrame(error=f"Unknown error occurred: {e}")
                yield TTSStoppedFrame(context_id=context_id)
                await self._disconnect()
                await self._connect()
                return
            yield None
        except Exception as e:
            yield ErrorFrame(error=f"Unknown error occurred: {e}")


class VartaloopHttpTTSService(_ExpressiveMixin, TTSService):
    """Text-to-speech over Vartaloop's HTTP API (``POST /v1/tts``).

    One request per sentence, the chunked PCM body forwarded as it arrives. Simpler than
    the WebSocket service and fine for pipelines without interruptions; a conversational
    agent should prefer :class:`VartaloopTTSService`.
    """

    Settings = VartaloopTTSSettings
    _settings: Settings

    def __init__(
        self,
        *,
        api_key: str | None = None,
        aiohttp_session: aiohttp.ClientSession | None = None,
        base_url: str = VARTALOOP_BASE_URL,
        sample_rate: int | None = None,
        settings: Settings | None = None,
        **kwargs,
    ):
        """Initialize the Vartaloop HTTP TTS service.

        Args:
            api_key: Vartaloop API key (``vt_live_…``). Read from ``VARTALOOP_API_KEY``
                when not given.
            aiohttp_session: Shared aiohttp session for HTTP requests. One is created
                when not given.
            base_url: The API base URL.
            sample_rate: Output sample rate; audio is resampled from 24 kHz when needed.
            settings: Runtime-updatable settings.
            **kwargs: Additional arguments passed to the parent class.
        """
        default_settings = _default_settings()
        if settings is not None:
            default_settings.apply_update(settings)

        super().__init__(
            push_start_frame=True,
            push_stop_frames=True,
            sample_rate=sample_rate,
            settings=default_settings,
            **kwargs,
        )

        self._api_key = _resolve_api_key(api_key)
        self._base_url = base_url.rstrip("/")
        self._session = aiohttp_session
        self._owns_session = aiohttp_session is None

    def can_generate_metrics(self) -> bool:
        """Check if this service can generate processing metrics.

        Returns:
            True, as the service reports time to first byte.
        """
        return True

    def get_expression_adapter(self) -> BaseExpressionAdapter:
        """Vartaloop's mood, sound and pause tags on an expressive voice, otherwise none.

        Returns:
            The expression adapter for the current voice.
        """
        return self._expression_adapter_for_voice(super().get_expression_adapter())

    def language_to_service_language(self, language: Language) -> str | None:
        """The voice decides the language; there is no language parameter.

        Args:
            language: The language to convert.

        Returns:
            None.
        """
        return None

    async def flush_audio(self, context_id: str | None = None):
        """End of the turn: forget the moods carried across its sentences.

        Args:
            context_id: The turn's context.
        """
        await super().flush_audio(context_id)
        self._drop_carry(context_id)

    async def on_audio_context_interrupted(self, context_id: str):
        """Forget the interrupted turn's carried moods."""
        self._drop_carry(context_id)
        await super().on_audio_context_interrupted(context_id)

    async def cleanup(self):
        """Release the HTTP session the service created."""
        await super().cleanup()
        if self._owns_session and self._session is not None:
            await self._session.close()
            self._session = None

    def _ensure_session(self) -> aiohttp.ClientSession:
        if self._session is None:
            self._session = aiohttp.ClientSession()
        return self._session

    @traced_tts
    async def run_tts(self, text: str, context_id: str) -> AsyncGenerator[Frame | None, None]:
        """Generate speech from text using the HTTP API.

        Args:
            text: The text to convert to speech.
            context_id: Unique identifier for this TTS context.

        Yields:
            Frame: Audio frames as the chunked response arrives.
        """
        try:
            prepared = _prepare_text(self._settings, text, self._carry(context_id))
        except ValueError as e:
            yield ErrorFrame(error=f"Vartaloop: {e}")
            return
        if prepared is None:
            return
        text = prepared
        request_id = uuid.uuid4().hex
        payload = _utterance_body(self._settings, text=text, request_id=request_id)
        payload["stream"] = True
        headers = {
            "Authorization": f"Bearer {self._api_key}",
            "Content-Type": "application/json",
        }

        try:
            await self.start_ttfb_metrics()

            async with self._ensure_session().post(
                f"{self._base_url}/v1/tts", json=payload, headers=headers
            ) as response:
                if response.status != 200:
                    error_text = await response.text()
                    logger.error(f"{self} error {response.status}: {error_text}")
                    yield ErrorFrame(error=f"Vartaloop error ({response.status}): {error_text}")
                    return

                await self.start_tts_usage_metrics(text)

                async for frame in self._stream_audio_frames_from_iterator(
                    response.content.iter_any(),
                    in_sample_rate=VARTALOOP_SAMPLE_RATE,
                    context_id=context_id,
                ):
                    await self.stop_ttfb_metrics()
                    yield frame
        except Exception as e:
            logger.error(f"{self} exception: {e}")
            yield ErrorFrame(error=f"Vartaloop error: {e}")
        finally:
            await self.stop_all_metrics()
