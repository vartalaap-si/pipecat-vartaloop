#
# Copyright (c) 2026, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Vartaloop expression adapter for Pipecat's expressive conversation (alpha).

The expressive voices (``hx6_…`` Hinglish v6, ``x_…`` English (US), ``hx_…`` Hinglish v5) take
direction as tags in the text: a mood is a pair around words, ``<happy> … </happy>``, a sound one
tag at a point, ``<laughs>``, and a pause ``<pause>`` (0.6 s) or ``<longpause>`` (0.9 s). With
expressive conversation on, Pipecat's universal tags are written in that markup::

    "<<happy>> Namaste! [[laugh]] [[pause 800]] Kaise ho?"     the unit, as the LLM wrote it
    "<happy> Namaste! </happy> <laughs> <longpause> <happy> Kaise ho? </happy>"    as it is sent
"""

from pipecat.adapters.tts.base_expression_adapter import BaseExpressionAdapter, delivery_tags
from pipecat.expressive.expression import (
    ExpressionCapabilities,
    ExpressionDelivery,
    ExpressionSound,
    ExpressionTerm,
)

from ._tags import ENGLISH_SOUNDS, HINGLISH_MOODS, HINGLISH_SOUNDS, MOODS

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

# The moods or sounds a universal name is performed by, best first: the first one the voice performs
# is used. What follows the first is for the Hinglish voices, which perform fewer. Universal names
# that every voice performs under the same name (happy, sad, curious, ...) need no entry.
_VOCABULARY: dict[str, list[str]] = {
    ExpressionDelivery.WHISPERING: ["whispers"],
    ExpressionDelivery.SHOUTING: ["shouts"],
    ExpressionDelivery.LOUD: ["shouts"],
    ExpressionDelivery.SCREAMING: ["shouts"],
    ExpressionDelivery.SOFT: ["softly"],
    ExpressionDelivery.MUTTERING: ["softly"],
    ExpressionDelivery.WARM: ["warm", "friendly"],
    ExpressionDelivery.SINCERE: ["warm", "empathetic"],
    ExpressionDelivery.TRUSTING: ["warm", "friendly"],
    ExpressionDelivery.GRATEFUL: ["grateful", "friendly"],
    ExpressionDelivery.AFFECTIONATE: ["loving", "tender"],
    ExpressionDelivery.MOVED: ["tender"],
    ExpressionDelivery.COMPASSIONATE: ["empathetic"],
    ExpressionDelivery.SYMPATHETIC: ["empathetic"],
    ExpressionDelivery.APOLOGETIC: ["apologetic", "empathetic"],
    ExpressionDelivery.REGRETFUL: ["apologetic", "empathetic"],
    ExpressionDelivery.REASSURING: ["reassuring", "soothing"],
    ExpressionDelivery.CALM: ["calm", "soothing"],
    ExpressionDelivery.SERENE: ["calm", "soothing"],
    ExpressionDelivery.PEACEFUL: ["calm", "soothing"],
    ExpressionDelivery.RELAXED: ["calm", "soothing"],
    ExpressionDelivery.PROFESSIONAL: ["professional", "confident"],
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
    ExpressionDelivery.FLIRTATIOUS: ["playful"],
    ExpressionDelivery.IRONIC: ["sarcastic"],
    ExpressionDelivery.MOCKING: ["mocking", "sarcastic"],
    ExpressionDelivery.QUESTIONING: ["curious"],
    ExpressionDelivery.THOUGHTFUL: ["serious"],
    ExpressionDelivery.CONTEMPLATIVE: ["serious"],
    ExpressionDelivery.DOUBTFUL: ["doubtful", "suspicious"],
    ExpressionDelivery.SKEPTICAL: ["doubtful", "suspicious"],
    ExpressionDelivery.CONFUSED: ["confused", "hesitant"],
    ExpressionDelivery.UNCERTAIN: ["hesitant"],
    ExpressionDelivery.INSECURE: ["hesitant"],
    ExpressionDelivery.CAUTIOUS: ["hesitant"],
    ExpressionDelivery.EMBARRASSED: ["embarrassed", "nervous"],
    ExpressionDelivery.SHEEPISH: ["embarrassed", "nervous"],
    ExpressionDelivery.WISTFUL: ["nostalgic"],
    ExpressionDelivery.UNHAPPY: ["sad"],
    ExpressionDelivery.DEJECTED: ["sad"],
    ExpressionDelivery.UPSET: ["sad"],
    ExpressionDelivery.DEPRESSED: ["gloomy", "melancholic"],
    ExpressionDelivery.SOMBER: ["gloomy", "melancholic"],
    ExpressionDelivery.PESSIMISTIC: ["gloomy", "melancholic"],
    ExpressionDelivery.HURT: ["heartbroken", "sad"],
    ExpressionDelivery.REJECTED: ["heartbroken", "sad"],
    ExpressionDelivery.CRYING: ["heartbroken", "sad"],
    ExpressionDelivery.GUILTY: ["guilty", "sad"],
    ExpressionDelivery.ASHAMED: ["ashamed", "sad"],
    ExpressionDelivery.RESIGNED: ["tired"],
    ExpressionDelivery.BORED: ["bored", "tired"],
    ExpressionDelivery.ANXIOUS: ["anxious", "worried"],
    ExpressionDelivery.SCARED: ["fearful"],
    ExpressionDelivery.THREATENED: ["fearful"],
    ExpressionDelivery.ALARMED: ["shocked"],
    ExpressionDelivery.APPALLED: ["shocked"],
    ExpressionDelivery.HYSTERICAL: ["panicked"],
    ExpressionDelivery.DESPERATE: ["desperate", "panicked"],
    ExpressionDelivery.AGITATED: ["frustrated"],
    ExpressionDelivery.DISGUSTED: ["disgusted", "annoyed"],
    ExpressionDelivery.MAD: ["angry"],
    ExpressionDelivery.OUTRAGED: ["furious", "angry"],
    ExpressionDelivery.ENVIOUS: ["jealous", "disappointed"],
    ExpressionDelivery.JEALOUS: ["jealous", "disappointed"],
    ExpressionDelivery.CONTEMPTUOUS: ["contemptuous", "sarcastic"],
    ExpressionDelivery.DISDAINFUL: ["contemptuous", "sarcastic"],
    ExpressionDelivery.DISMISSIVE: ["indifferent", "annoyed"],
    ExpressionDelivery.INDIFFERENT: ["indifferent", "serious"],
    ExpressionDelivery.DEADPAN: ["indifferent", "serious"],
    ExpressionDelivery.DISTANT: ["cold", "serious"],
    # universal names since Pipecat 1.19
    "afraid": ["fearful"],
    "assertive": ["authoritative"],
    "laughing": ["amused"],
    "mumbling": ["softly"],
    ExpressionSound.LAUGH: ["laughs"],
    ExpressionSound.LAUGH_HARDER: ["laughs"],
    ExpressionSound.START_LAUGHING: ["laughs"],
    ExpressionSound.CACKLE: ["laughs"],
    ExpressionSound.CHUCKLE: ["chuckles"],
    ExpressionSound.GIGGLE: ["giggles"],
    ExpressionSound.SIGH: ["sighs"],
    ExpressionSound.GASP: ["gasps"],
    ExpressionSound.LIGHT_BREATH: ["breath"],
    ExpressionSound.DEEP_BREATH: ["breath"],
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

    Part of expressive conversation (alpha), for the expressive voices. Every request is its own
    utterance to the server, so a delivery is written as a closed pair around the words it colours
    and nothing is left open past the request. Sounds and pauses are single tags.
    """

    def __init__(self, *, hinglish: bool = False):
        """Initialize the adapter.

        Args:
            hinglish: Offer what the Hinglish voices (``hx6_…``, ``hx_…``) perform well, 49 moods
                and 14 sounds, instead of the 82 moods and 12 sounds of the English (US) ones.
        """
        self._moods = HINGLISH_MOODS if hinglish else MOODS
        self._sounds = HINGLISH_SOUNDS if hinglish else ENGLISH_SOUNDS

    def capabilities(self) -> ExpressionCapabilities:
        """The moods and sounds the voices perform, and the two pauses."""
        moods = sorted(self._moods)
        return ExpressionCapabilities(
            sounds=[ExpressionTerm(name) for name in sorted(self._sounds)],
            delivery=[ExpressionTerm(name, _MOOD_NOTES.get(name, "")) for name in moods],
            pause_range_ms=(_PAUSE_MS, _LONG_PAUSE_MS),
            service_vocabulary=dict(_VOCABULARY),
        )

    def format_text(
        self, text: str, delivery: list[str], previous_delivery: list[str] | None
    ) -> str:
        """Wrap the words in their mood: the innermost, since a voice has one mood at a time."""
        tags = [t for t in delivery_tags(delivery, {}) if t in self._moods]
        if not tags or not text.strip():
            return text
        return f" <{tags[-1]}> {text.strip()} </{tags[-1]}> "

    def format_sound(self, name: str) -> str:
        """A sound tag, set apart from the words."""
        return f" <{name}> " if name in self._sounds else ""

    def format_pause(self, duration_ms: int) -> str:
        """``<pause>`` up to halfway to the long pause, ``<longpause>`` beyond."""
        long = duration_ms >= (_PAUSE_MS + _LONG_PAUSE_MS) / 2
        return " <longpause> " if long else " <pause> "
