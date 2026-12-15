#!/usr/bin/env python3
"""Download all dplava GitHub repos as zip archives to /tmp/virginias-input/ on EC2.

VaFileHarvester expects ZIP files directly in the endpoint directory.
GitHub provides archive zips at:
  https://github.com/dplava/{repo}/archive/refs/heads/{branch}.zip

After downloading, updates i3.conf locally so the endpoint points at the
EC2 local path. You still need to git commit + push i3.conf and update the
box's conf before running the ingest: 2_preflight.py --hub virginias does it
(git fetch + reset --hard; never git pull on the box).

Usage:
    python3 special_cases/virginias/virginias_download.py
"""
import base64
import json
import os
import re
import subprocess
import sys
import time


def _load_dotenv():
    cfg = {}
    env_file = os.path.normpath(
        os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".env")
    )
    if os.path.exists(env_file):
        with open(env_file) as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    k, v = line.split("=", 1)
                    cfg[k.strip()] = os.path.expanduser(v.strip().strip('"').strip("'"))
    creds = cfg.get("AWS_SHARED_CREDENTIALS_FILE")
    if creds:
        os.environ.setdefault("AWS_SHARED_CREDENTIALS_FILE", creds)
    return cfg

_env = _load_dotenv()
_env_file_exists = os.path.exists(os.path.normpath(
    os.path.join(os.path.dirname(os.path.abspath(__file__)), "..", "..", "..", ".env")
))
DEST        = "/tmp/virginias-input"
INSTANCE_ID = os.environ.get("INGEST_INSTANCE_ID") or _env.get("INGEST_INSTANCE_ID", "i-0a0def8581efef783")
AWS_PROFILE: str | None = (
    os.environ.get("AWS_PROFILE")
    or _env.get("AWS_PROFILE")
    or ("dpla" if _env_file_exists else None)
)
REGION      = "us-east-1"

REPOS = [
    ("uva",      "master"),
    ("vt",       "master"),
    ("wvu",      "master"),
    ("wm",       "master"),
    ("gmu",      "master"),
    ("vcu",      "master"),
    ("vmfa",     "master"),
    ("vamve",    "main"),
    ("marshall", "main"),
    ("wlu",      "main"),
    ("hsc",      "main"),
]


def ssm_run(shell_cmd: str, poll_seconds: int = 600) -> tuple[str, str]:
    encoded = base64.b64encode(shell_cmd.encode()).decode("ascii")
    wrapped = f"sudo -u ec2-user bash -lc 'echo {encoded} | base64 -d | bash -l'"
    params  = json.dumps({"commands": [wrapped]})
    profile = ["--profile", AWS_PROFILE] if AWS_PROFILE else []

    r = subprocess.run(
        ["aws", "ssm", "send-command"]
        + profile
        + ["--region", REGION,
           "--instance-ids", INSTANCE_ID,
           "--document-name", "AWS-RunShellScript",
           "--timeout-seconds", "30",
           "--parameters", params,
           "--query", "Command.CommandId",
           "--output", "text"],
        capture_output=True, text=True,
    )
    if r.returncode != 0:
        sys.exit(f"send-command failed:\n{r.stderr.strip()}")

    cmd_id = r.stdout.strip()
    print(f"  SSM cmd: {cmd_id}")

    elapsed = 0
    interval = 10
    while elapsed < poll_seconds:
        time.sleep(interval)
        elapsed += interval
        status = subprocess.run(
            ["aws", "ssm", "get-command-invocation"]
            + profile
            + ["--region", REGION,
               "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
               "--query", "Status", "--output", "text"],
            capture_output=True, text=True,
        ).stdout.strip()
        print(f"  [{elapsed}s] {status}")
        if status not in ("Pending", "InProgress", "Delayed"):
            break

    out = subprocess.run(
        ["aws", "ssm", "get-command-invocation"]
        + profile
        + ["--region", REGION,
           "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
           "--query", "StandardOutputContent", "--output", "text"],
        capture_output=True, text=True,
    ).stdout.strip()

    err = subprocess.run(
        ["aws", "ssm", "get-command-invocation"]
        + profile
        + ["--region", REGION,
           "--command-id", cmd_id, "--instance-id", INSTANCE_ID,
           "--query", "StandardErrorContent", "--output", "text"],
        capture_output=True, text=True,
    ).stdout.strip()

    return out, err


def download_zips():
    curl_cmds = " && ".join(
        f"curl -L -o {DEST}/{repo}.zip https://github.com/dplava/{repo}/archive/refs/heads/{branch}.zip"
        f" && echo 'OK: {repo}'"
        for repo, branch in REPOS
    )
    shell_cmd = f"rm -rf {DEST} && mkdir -p {DEST} && {curl_cmds} && echo DONE && ls -lh {DEST}/"

    print(f"\nDownloading {len(REPOS)} dplava repo zips to EC2:{DEST} ...")
    out, err = ssm_run(shell_cmd, poll_seconds=600)
    if out:
        print(out)
    if err:
        print(f"stderr: {err}")


def resolve_conf_path():
    """Same precedence as 2_preflight.py: I3_CONF, then INGESTION3_CONF_REPO, then the sibling repo."""
    if os.environ.get("I3_CONF"):
        return os.path.expanduser(os.environ["I3_CONF"])
    conf_repo = os.environ.get("INGESTION3_CONF_REPO") or _env.get("INGESTION3_CONF_REPO")
    if conf_repo:
        return os.path.join(os.path.expanduser(conf_repo), "i3.conf")
    return os.path.normpath(os.path.join(os.path.dirname(os.path.abspath(__file__)),
                                         "..", "..", "..", "..", "ingestion3-conf", "i3.conf"))


def update_i3conf():
    conf_path = resolve_conf_path()
    if not os.path.exists(conf_path):
        print(f"  Could not find i3.conf at {conf_path} — update manually:")
        print(f'  virginias.harvest.endpoint = "{DEST}"')
        return None

    with open(conf_path) as f:
        content = f.read()

    new_content = re.sub(
        r'^(virginias\.harvest\.endpoint\s*=\s*).*$',
        rf'\g<1>"{DEST}"',
        content,
        flags=re.MULTILINE,
    )

    if new_content == content:
        print(f"  virginias.harvest.endpoint not found in {conf_path} — update manually.")
        return None

    with open(conf_path, "w") as f:
        f.write(new_content)
    print(f'  {conf_path} updated: virginias.harvest.endpoint = "{DEST}"')
    return conf_path


def main():
    download_zips()

    print("\nUpdating i3.conf locally ...")
    conf_path = update_i3conf() or resolve_conf_path()

    print(f"""
Next steps:
  1. git commit + push {conf_path}
  2. python3 2_preflight.py --hub virginias   (offers to pull the box's repos)
  3. python3 3_launch_ingest.py virginias
""")


if __name__ == "__main__":
    main()
