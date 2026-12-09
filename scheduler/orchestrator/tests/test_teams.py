"""Tests for the Slack-to-Teams conversion."""

import json
import re
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from scheduler.orchestrator.teams import slack_to_teams, teams_card


def _texts(card):
    return [b["text"] for b in card["attachments"][0]["content"]["body"]]


class TestSlackToTeams:
    def test_bold_link_emoji_and_backticks(self):
        text = ":rocket: *maryland ingest queued* by `me` <https://example.org/run/1|View run>"
        assert slack_to_teams(text) == "🚀 **maryland ingest queued** by me [View run](https://example.org/run/1)"

    def test_bare_link(self):
        assert slack_to_teams("see <https://dp.la>") == "see https://dp.la"

    def test_mentions_are_removed(self):
        text = "<!here> <@U0ABC123> <!subteam^S0GRP|@ops> done"
        assert slack_to_teams(text) == "done"

    def test_date_token_is_kept(self):
        assert "<!date^1392734382^{date}|Feb 18>" in slack_to_teams("at <!date^1392734382^{date}|Feb 18>")

    def test_unknown_emoji_and_plain_asterisks_are_left_alone(self):
        # Stray asterisks are escaped so Teams does not read them as italics.
        assert slack_to_teams(":not_an_emoji: 2*3*4") == ":not_an_emoji: 2\\*3\\*4"


class TestTeamsCard:
    def test_one_block_per_line_with_gap_after_blank_line(self):
        card = teams_card("*title*\nline two\n\nafter gap")
        body = card["attachments"][0]["content"]["body"]
        assert _texts(card) == ["**title**", "line two", "after gap"]
        assert [b["spacing"] for b in body] == ["None", "None", "Medium"]

    def test_code_fence_is_monospace_and_not_converted(self):
        card = teams_card(":warning: failed\n```a *b* :x:\nsecond```")
        body = card["attachments"][0]["content"]["body"]
        # Shown as typed: markdown characters are escaped, emoji names are kept.
        assert _texts(card) == ["⚠️ failed", "a \\*b\\* :x:", "second"]
        assert [b.get("fontType") for b in body] == [None, "Monospace", "Monospace"]

    def test_code_fence_escapes_list_markers_and_links(self):
        card = teams_card("```4. file_name [x](y)\n- item```")
        assert _texts(card) == ["4\\. file\\_name \\[x\\](y)", "\\- item"]

    def test_payload_shape(self):
        card = teams_card("hello")
        assert card["type"] == "message"
        attachment = card["attachments"][0]
        assert attachment["contentType"] == "application/vnd.microsoft.card.adaptive"
        assert attachment["content"]["type"] == "AdaptiveCard"

    def test_empty_text_still_gives_a_valid_card(self):
        assert len(teams_card("")["attachments"][0]["content"]["body"]) == 1

    def test_runs_as_a_script(self):
        script = Path(__file__).resolve().parents[1] / "teams.py"
        out = subprocess.run(
            [sys.executable, str(script), ":x: *fail*"], capture_output=True, text=True, check=True
        )
        assert _texts(json.loads(out.stdout)) == ["❌ **fail**"]


REPO_ROOT = Path(__file__).resolve().parents[3]
WORKFLOWS = ["ingest-hub.yml", "ingest-monthly.yml", "kill-batch.yml"]
# The shapes of message the workflows send: emoji, bold, backticks and a link.
WORKFLOW_MESSAGES = [
    ":rocket: *maryland ingest queued* — triggered by someone via GHA — <https://example.org/runs/1|View run>",
    ":white_check_mark: *maryland preflight passed* — EC2 up, repos synced, launching ingest",
    ":x: *Hub ingest job FAILED* — `maryland` (triggered by someone) — <https://example.org/runs/1|View run>",
    ":octagonal_sign: *Monthly batch killed* by someone — <https://example.org/runs/1|View run>",
    "<!here> :x: *Monthly batch launch FAILED* — triggered by someone",
]


def _workflow_filter(name, key):
    """Read a jq filter out of a workflow's top-level env block."""
    text = (REPO_ROOT / ".github" / "workflows" / name).read_text()
    single = re.search(rf"^  {key}: '(.*)'$", text, re.M)
    if single:
        return single.group(1)
    folded = re.search(rf"^  {key}: >-\n((?:    .*\n)+)", text, re.M)
    return " ".join(line.strip() for line in folded.group(1).splitlines())


@pytest.mark.skipif(shutil.which("jq") is None, reason="jq is not installed")
@pytest.mark.parametrize("workflow", WORKFLOWS)
def test_workflow_jq_filter_agrees_with_python(workflow):
    """The workflows convert with jq, not teams.py; the two must give the same card text."""
    program = f"{_workflow_filter(workflow, 'SLACK_MIRROR_JQ')} | {_workflow_filter(workflow, 'TEAMS_MIRROR_JQ')}"
    for message in WORKFLOW_MESSAGES:
        out = subprocess.run(
            ["jq", "-c", program],
            input=json.dumps({"channel": "C0", "text": message}),
            capture_output=True,
            text=True,
            check=True,
        )
        assert _texts(json.loads(out.stdout)) == _texts(teams_card(message)), message
