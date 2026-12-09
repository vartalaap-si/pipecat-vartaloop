#
# Copyright (c) 2026, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Vartaloop expression adapter for Pipecat's expressive conversation (alpha).

The expressive voices (``hx_…`` Hinglish v5 Expressive, ``x_…`` English (US) Expressive) take
direction as tags in the text: a mood is a pair around words, ``<warm> … </warm>``, a sound one
tag at a point, ``<laughs>``, and a pause ``<pause>`` (0.6 s) or ``<longpause>`` (0.9 s). With
expressive conversation on, Pipecat's universal tags are written in that markup::

    "<<warm>> Namaste! [[laugh]] [[pause 800]] Kaise ho?"     the unit, as the LLM wrote it
    "<warm> Namaste! </warm> <laughs> <longpause> <warm> Kaise ho? </warm>"    sent to Vartaloop
"""

from pipecat.adapters.tts.base_expression_adapter import BaseExpressionAdapter, delivery_tags
from pipecat.expressive.expression import (
    ExpressionCapabilities,
    ExpressionDelivery,
    ExpressionSound,
    ExpressionTerm,
)

from ._tags import MOODS, SOUNDS

# What a few moods are for, where the name alone doesn't say.
_MOOD_NOTES = {
    "whispers": "to share something quietly or in confidence",
    "softly": "to speak gently and quietly",
    "slow": "to say something carefully, such as a number, a code or an address",
    "fast": "to say something in passing",
    "enunciated": "to say each word clearly, such as a name or a spelling",
    "highpitch": "a higher voice, such as for surprise or delight",
    "lowpitch": "a lower voice, such as for gravity",
    "reassuring": "to put a worried caller at ease",
}

# The mood or sound a universal name is performed by, where Vartaloop calls it something else.
# Universal names that are also moods (warm, calm, happy, ...) need no entry.
_VOCABULARY: dict[ExpressionDelivery | ExpressionSound, list[str]] = {
    ExpressionDelivery.WHISPERING: ["whispers"],
    ExpressionDelivery.SHOUTING: ["shouts"],
    ExpressionDelivery.LOUD: ["shouts"],
    ExpressionDelivery.SCREAMING: ["shouts"],
    ExpressionDelivery.SOFT: ["softly"],
    ExpressionDelivery.MUTTERING: ["softly"],
    ExpressionDelivery.AFFECTIONATE: ["loving"],
    ExpressionDelivery.COMPASSIONATE: ["empathetic"],
    ExpressionDelivery.SYMPATHETIC: ["empathetic"],
    ExpressionDelivery.SINCERE: ["warm"],
    ExpressionDelivery.MOVED: ["tender"],
    ExpressionDelivery.SERENE: ["calm"],
    ExpressionDelivery.PEACEFUL: ["calm"],
    ExpressionDelivery.RELAXED: ["calm"],
    ExpressionDelivery.CONTENT: ["happy"],
    ExpressionDelivery.SATISFIED: ["happy"],
    ExpressionDelivery.ELATED: ["delighted"],
    ExpressionDelivery.EUPHORIC: ["excited"],
    ExpressionDelivery.ANTICIPATING: ["excited"],
    ExpressionDelivery.TRIUMPHANT: ["proud"],
    ExpressionDelivery.OPTIMISTIC: ["hopeful"],
    ExpressionDelivery.AMAZED: ["awed"],
    ExpressionDelivery.IMPRESSED: ["awed"],
    ExpressionDelivery.MISCHIEVOUS: ["playful"],
    ExpressionDelivery.CUTE: ["playful"],
    ExpressionDelivery.IRONIC: ["sarcastic"],
    ExpressionDelivery.QUESTIONING: ["curious"],
    ExpressionDelivery.THOUGHTFUL: ["serious"],
    ExpressionDelivery.CONTEMPLATIVE: ["serious"],
    ExpressionDelivery.SKEPTICAL: ["doubtful"],
    ExpressionDelivery.UNCERTAIN: ["hesitant"],
    ExpressionDelivery.INSECURE: ["hesitant"],
    ExpressionDelivery.CAUTIOUS: ["hesitant"],
    ExpressionDelivery.SHEEPISH: ["embarrassed"],
    ExpressionDelivery.REGRETFUL: ["apologetic"],
    ExpressionDelivery.WISTFUL: ["nostalgic"],
    ExpressionDelivery.UNHAPPY: ["sad"],
    ExpressionDelivery.DEJECTED: ["sad"],
    ExpressionDelivery.DEPRESSED: ["gloomy"],
    ExpressionDelivery.SOMBER: ["gloomy"],
    ExpressionDelivery.PESSIMISTIC: ["gloomy"],
    ExpressionDelivery.HURT: ["heartbroken"],
    ExpressionDelivery.UPSET: ["sad"],
    ExpressionDelivery.REJECTED: ["heartbroken"],
    ExpressionDelivery.RESIGNED: ["tired"],
    ExpressionDelivery.CRYING: ["heartbroken"],
    ExpressionDelivery.SCARED: ["fearful"],
    ExpressionDelivery.THREATENED: ["fearful"],
    ExpressionDelivery.ALARMED: ["shocked"],
    ExpressionDelivery.APPALLED: ["shocked"],
    ExpressionDelivery.HYSTERICAL: ["panicked"],
    ExpressionDelivery.AGITATED: ["frustrated"],
    ExpressionDelivery.MAD: ["angry"],
    ExpressionDelivery.OUTRAGED: ["furious"],
    ExpressionDelivery.ENVIOUS: ["jealous"],
    ExpressionDelivery.DISDAINFUL: ["contemptuous"],
    ExpressionDelivery.DISMISSIVE: ["indifferent"],
    ExpressionDelivery.DEADPAN: ["indifferent"],
    ExpressionDelivery.DISTANT: ["cold"],
    ExpressionSound.LAUGH: ["laughs"],
    ExpressionSound.LAUGH_HARDER: ["laughs"],
    ExpressionSound.START_LAUGHING: ["laughs"],
    ExpressionSound.CACKLE: ["laughs"],
    ExpressionSound.CHUCKLE: ["chuckles"],
    ExpressionSound.GIGGLE: ["giggles"],
    ExpressionSound.SIGH: ["sighs"],
    ExpressionSound.GASP: ["gasps"],
    ExpressionSound.LIGHT_BREATH: ["breath"],
    ExpressionSound.DEEP_BREATH: ["inhale"],
    ExpressionSound.SHARP_EXHALE: ["exhale"],
    ExpressionSound.CLEAR_THROAT: ["clearsthroat"],
    ExpressionSound.TONGUE_CLICK: ["tsk"],
    ExpressionSound.HUM: ["hums"],
    ExpressionSound.COUGH: ["coughs"],
    ExpressionSound.SNIFF: ["sniffs"],
    ExpressionSound.SNIFFLE: ["sniffs"],
    ExpressionSound.GROAN: ["groans"],
    ExpressionSound.YAWN: ["yawns"],
    ExpressionSound.CRY: ["cries"],
    ExpressionSound.SOB: ["cries"],
    ExpressionSound.SNORT: ["snorts"],
    ExpressionSound.SCOFF: ["snorts"],
}

# <pause> is 0.6 s and <longpause> 0.9 s; a pause asked for is clamped to that range.
_PAUSE_MS = 600
_LONG_PAUSE_MS = 900


class VartaloopExpressionAdapter(BaseExpressionAdapter):
    """Formats expression tags as Vartaloop's mood, sound and pause tags.

    Part of expressive conversation (alpha), for the expressive voices (``hx_…``, ``x_…``). Every
    request is its own utterance to the server, so a delivery is written as a closed pair around
    the words it colours, nested when there are several (``<warm> <slow> … </slow> </warm>``), and
    nothing is left open past the request. Sounds and pauses are single tags.
    """

    def capabilities(self) -> ExpressionCapabilities:
        """The 82 moods, the 17 sounds and the two pauses."""
        return ExpressionCapabilities(
            sounds=[ExpressionTerm(name) for name in sorted(SOUNDS)],
            delivery=[ExpressionTerm(name, _MOOD_NOTES.get(name, "")) for name in sorted(MOODS)],
            pause_range_ms=(_PAUSE_MS, _LONG_PAUSE_MS),
            service_vocabulary=dict(_VOCABULARY),
        )

    def format_text(
        self, text: str, delivery: list[str], previous_delivery: list[str] | None
    ) -> str:
        """Wrap the words in their moods, outermost first."""
        tags = [t for t in delivery_tags(delivery, {}) if t in MOODS]
        if not tags or not text.strip():
            return text
        opening = " ".join(f"<{t}>" for t in tags)
        closing = " ".join(f"</{t}>" for t in reversed(tags))
        return f" {opening} {text.strip()} {closing} "

    def format_sound(self, name: str) -> str:
        """A sound tag, set apart from the words."""
        return f" <{name}> " if name in SOUNDS else ""

    def format_pause(self, duration_ms: int) -> str:
        """``<pause>`` up to halfway to the long pause, ``<longpause>`` beyond."""
        long = duration_ms >= (_PAUSE_MS + _LONG_PAUSE_MS) / 2
        return " <longpause> " if long else " <pause> "
