"""Turn a Slack-formatted notification into a Microsoft Teams message.

Every notification in this repo is written in Slack's markup. A Teams channel
webhook (the Workflows app's "when a webhook request is received" trigger)
does not accept that: it wants an Adaptive Card, and its text uses a different
markup. This module does the conversion so one message can go to both.

It has no dependencies beyond the standard library and runs on any Python 3,
because the shell scripts call it directly:

    python3 scheduler/orchestrator/teams.py "message text"

prints the JSON payload to post to the Teams webhook.
"""

import json
import re
import sys

# The Slack emoji names this repo's notifications use. Teams shows an unknown
# ":name:" as literal text, so a name missing from this table is harmless; add
# it when you add the emoji to a message.
EMOJI = {
    "arrow_down": "⬇️",
    "arrow_forward": "▶️",
    "arrow_right": "➡️",
    "arrow_up": "⬆️",
    "arrows_counterclockwise": "🔄",
    "bar_chart": "📊",
    "calendar": "📆",
    "checkered_flag": "🏁",
    "clipboard": "📋",
    "cloud": "☁️",
    "double_vertical_bar": "⏸️",
    "email": "✉️",
    "fast_forward": "⏩",
    "hammer": "🔨",
    "heartbeat": "💓",
    "hourglass": "⌛",
    "large_green_circle": "🟢",
    "mag": "🔍",
    "no_entry_sign": "🚫",
    "octagonal_sign": "🛑",
    "package": "📦",
    "rocket": "🚀",
    "rotating_light": "🚨",
    "seedling": "🌱",
    "skull": "💀",
    "sparkles": "✨",
    "tada": "🎉",
    "test_tube": "🧪",
    "warning": "⚠️",
    "wastebasket": "🗑️",
    "white_check_mark": "✅",
    "world_map": "🗺️",
    "x": "❌",
}

# <!here>, <!channel>, <@USERID>, user groups and the like. They belong to the
# primary Slack workspace: they must not ping anyone in a mirror, and mean
# nothing in Teams. <!date^...> tokens are left alone.
MENTION_RE = re.compile(r"<(?:@|!(?!date\^))[^>]*>\s?")
# <url|label> or <url>
_LINK_RE = re.compile(r"<(https?://[^|>\s]+)(?:\|([^>]+))?>")
# Slack bold is *text*; any other asterisk is just an asterisk.
_BOLD_OR_STAR_RE = re.compile(r"(?<![*\w])\*([^*\n]+?)\*(?![*\w])|\*")
_EMOJI_RE = re.compile(r":([a-z0-9_+-]+):")
# A Teams card always reads its text as markdown, even in a monospace block.
# Characters that would be taken as emphasis, a link or a list marker are
# backslash-escaped so they show as typed.
_MARKDOWN_CHARS_RE = re.compile(r"([\\*_\[\]])")
_LIST_NUMBER_RE = re.compile(r"^(\s*\d+)([.)])")
_LIST_BULLET_RE = re.compile(r"^(\s*)([-+#>])(?=\s)")


def _literal(text):
    """Escape a line so Teams shows it exactly as written."""
    text = _MARKDOWN_CHARS_RE.sub(r"\\\1", text)
    text = _LIST_NUMBER_RE.sub(r"\1\\\2", text)
    return _LIST_BULLET_RE.sub(r"\1\\\2", text)


def slack_to_teams(text):
    """Rewrite one line of Slack markup as the markup a Teams card understands."""
    text = MENTION_RE.sub("", text)
    text = _LINK_RE.sub(lambda m: f"[{m[2]}]({m[1]})" if m[2] else m[1], text)
    # Teams bold is **text**. A stray asterisk is escaped, or 2*3*4 would come
    # out as italics.
    text = _BOLD_OR_STAR_RE.sub(lambda m: f"**{m[1]}**" if m[1] else r"\*", text)
    # Teams cards have no inline code style; show the text without the backticks.
    text = text.replace("`", "")
    return _EMOJI_RE.sub(lambda m: EMOJI.get(m.group(1), m.group(0)), text)


def teams_card(text):
    """Build the Teams webhook payload (an Adaptive Card) for a Slack message.

    Each line becomes its own text block, because a card's markup does not
    reliably keep single line breaks. Lines inside a ``` fence are shown in a
    monospace font, exactly as written.
    """
    blocks = []
    in_fence = False
    gap = False  # a blank line was seen: add space before the next block
    for raw_line in text.split("\n"):
        # A fence can open or close anywhere on a line, e.g. ```summary```.
        parts = raw_line.split("```")
        for index, part in enumerate(parts):
            if index:
                in_fence = not in_fence
            if not part.strip():
                continue
            block = {
                "type": "TextBlock",
                "wrap": True,
                "text": _literal(part) if in_fence else slack_to_teams(part),
                "spacing": "Medium" if gap else "None",
            }
            if in_fence:
                block["fontType"] = "Monospace"
            blocks.append(block)
            gap = False
        if not raw_line.strip():
            gap = True
    return {
        "type": "message",
        "attachments": [
            {
                "contentType": "application/vnd.microsoft.card.adaptive",
                "content": {
                    "$schema": "http://adaptivecards.io/schemas/adaptive-card.json",
                    "type": "AdaptiveCard",
                    "version": "1.4",
                    "msteams": {"width": "Full"},
                    # A card must have a body, even for an empty message.
                    "body": blocks or [{"type": "TextBlock", "wrap": True, "text": " "}],
                },
            }
        ],
    }


if __name__ == "__main__":
    if len(sys.argv) != 2:
        sys.exit("usage: teams.py <message text>")
    print(json.dumps(teams_card(sys.argv[1])))
