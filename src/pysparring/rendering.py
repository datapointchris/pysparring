"""How a comparison prints: to the console, and as plain text for an assertion message or a log."""

import io
import re
from typing import Any

from rich.console import Console
from rich.text import Text

# A whole OSC sequence, a whole CSI sequence, any other ESC sequence, then each C0 or C1 byte but newline and tab.
# rich drops only BEL, BS, VT, FF and CR. The rest could set the clipboard or hide the lines around them.
CONTROL_SEQUENCE = re.compile(
    r'(?:\x1b\]|\x9d)[^\x07\x1b\x9c]*(?:\x07|\x1b\\|\x9c)|(?:\x1b\[|\x9b)[0-?]*[ -/]*[@-~]|\x1b[ -/]*[0-~]|[\x00-\x08\x0b-\x1f\x7f-\x9f]'
)


def show(renderable: Any) -> None:
    """Print to the terminal or notebook. Long lines are left whole, so a diff line keeps its marker when it wraps."""
    Console().print(renderable, soft_wrap=True)


def plain_text(renderable: Any) -> str:
    """A report as text without color, 120 columns wide, for an assertion message or a log."""
    buffer = io.StringIO()
    Console(file=buffer, width=120, color_system=None, force_terminal=False, force_jupyter=False).print(renderable, soft_wrap=True)
    return buffer.getvalue()


def literal_text(text: str, style: str = '') -> Text:
    """Text that holds a name, a value or a plan line, printed as plain characters.

    Its terminal control sequences are stripped. rich reads a str in a table as markup and a Text as
    it stands, so a bracket in a value is neither a style tag nor an error.
    """
    return Text(CONTROL_SEQUENCE.sub('', text), style=style)


def cell(value: Any, style: str = '') -> Text:
    """A value as a report shows it. A string keeps its quotes, so a stray space or a case change is visible."""
    if value is None:
        return literal_text('null', style)
    if isinstance(value, str):
        return literal_text(repr(value), style)
    return literal_text(str(value), style)


def count(value: int) -> str:
    """A count with thousands separators."""
    return f'{value:,}'


def counted(value: int, noun: str) -> str:
    """A count and its noun, plural unless the count is 1."""
    return f'{value:,} {noun}' if value == 1 else f'{value:,} {noun}s'
