#
# Copyright (c) 2027, Vartaloop
#
# SPDX-License-Identifier: BSD 2-Clause License
#

"""Cutting a streamed reply into sentences without cutting a hesitation in two."""

from collections.abc import AsyncIterator, Callable, Sequence

from pipecat.utils.string import StartEndTags
from pipecat.utils.text.base_text_aggregator import Aggregation, TextType
from pipecat.utils.text.skip_tags_aggregator import SkipTagsAggregator


class HesitationAggregator(SkipTagsAggregator):
    """Pipecat's sentence aggregator, except that a hesitation does not end a sentence.

    Hinglish v6 hesitates at three dots and goes on in the same breath: "मुझे लगता है... कि कल तक
    हो जाएगा". Pipecat ends a sentence there, and the voice would finish one thought and start
    another. So a sentence that stops at dots waits for the next one and is spoken with it.
    """

    def __init__(self, tags: Sequence[StartEndTags], *, hesitates: Callable[[], bool], **kwargs):
        """Initialize the aggregator.

        Args:
            tags: The tag pairs whose text is never cut.
            hesitates: Whether the voice of the moment hesitates at three dots.
            **kwargs: Additional arguments passed to SkipTagsAggregator.
        """
        super().__init__(tags, **kwargs)
        self._hesitates = hesitates
        self._held = ""

    @property
    def text(self) -> Aggregation:
        """The text that is waiting to be completed."""
        text = super().text
        return Aggregation(text=self._held + text.text, type=text.type)

    async def aggregate(self, text: str) -> AsyncIterator[Aggregation]:
        """Aggregate text and yield the sentences it completes.

        Args:
            text: Text to aggregate.

        Yields:
            The sentences, a hesitation together with what follows it.
        """
        async for aggregation in super().aggregate(text):
            sentence = self._held + aggregation.text
            if (
                aggregation.type == TextType.SENTENCE
                and sentence.endswith("..")
                and self._hesitates()
            ):
                self._held = sentence + " "
            else:
                self._held = ""
                yield Aggregation(text=sentence, type=aggregation.type)

    async def flush(self) -> Aggregation | None:
        """Return what is left at the end of the reply, a hesitation included."""
        held, self._held = self._held, ""
        rest = await super().flush()
        if not held:
            return rest
        return Aggregation(
            text=(held + (rest.text if rest else "")).strip(), type=TextType.SENTENCE
        )

    async def handle_interruption(self):
        """Forget the text that was waiting."""
        await super().handle_interruption()
        self._held = ""

    async def reset(self):
        """Forget the text that was waiting."""
        await super().reset()
        self._held = ""
