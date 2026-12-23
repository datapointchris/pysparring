"""How a report holds text that came from the compared data."""

from pysparring.rendering import literal_text


def test_text_from_the_data_loses_every_control_sequence_and_keeps_its_brackets():
    text = 'a\x1b]52;c;cHduZWQ=\x07b\x1b]0;title\x1b\\c\x1b[2J\x1b[31md\x9b1Ae\x1b(Bf\x07\r\x00\x85\tg\nh[/x]'
    assert literal_text(text).plain == 'abcdef\tg\nh[/x]'
