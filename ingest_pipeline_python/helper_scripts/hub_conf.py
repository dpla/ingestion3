"""Shared i3.conf and SSM helpers, importable under a plain name.

The helpers live in 2_preflight.py. Python can't import a module whose name
starts with a digit, so the other pipeline scripts import them from here:

    from helper_scripts.hub_conf import lookup_hub_in_conf, list_scheduled_hubs
"""

import importlib.util
import os

_path = os.path.join(os.path.dirname(os.path.dirname(os.path.abspath(__file__))), "2_preflight.py")
_spec = importlib.util.spec_from_file_location("preflight", _path)
_preflight = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(_preflight)

CONF_PATH = _preflight.CONF_PATH
INSTANCE_ID = _preflight.INSTANCE_ID
MONTH_NAMES = _preflight.MONTH_NAMES
PIPELINE_PROCS_CMD = _preflight.PIPELINE_PROCS_CMD
REPO_PATH = _preflight.REPO_PATH
S3_PREFIX_ALIASES = _preflight.S3_PREFIX_ALIASES
s3_prefix = _preflight.s3_prefix
SPECIAL_CASE_NOTES = _preflight.SPECIAL_CASE_NOTES
hub_note = _preflight.hub_note
list_scheduled_hubs = _preflight.list_scheduled_hubs
lookup_hub_in_conf = _preflight.lookup_hub_in_conf
ssm_run = _preflight.ssm_run
