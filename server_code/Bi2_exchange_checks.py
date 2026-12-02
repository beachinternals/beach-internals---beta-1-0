# COPIED UNCHANGED from beach-cv tools/validate_exchange.py (commit b3dd767).
# Do not edit here: change it in beach-cv, then copy it over again, so the Mac and Anvil
# always run exactly the same checks. In Anvil, call:  errors, warnings = check(data)
# /// script
# requires-python = ">=3.10"
# dependencies = []
# ///
"""The importer checks for a beach-cv -> BeachInternals 2.0 exchange file (docs/beach-cv-to-2.0-Exchange-Format.md,
section 10), as one function, check(data), so Anvil's importer can use the same code.

  uv run tools/validate_exchange.py "output/<match_id>/<match_id>_bi2.json"

Errors stop an import; warnings import with a flag. Not checked here: re-imports replacing a match's rows (the
importer's job).
"""

import argparse
import json
import sys
import uuid
from collections import Counter
from pathlib import Path

SCHEMA_MAJOR = "0"
SLOTS = ("A1", "A2", "B1", "B2")
TYPES = {"serve", "receive", "set", "attack", "dig", "block", "free_ball", "free_ball_received", "landing"}
CONFS = {"anchored", "linked", "inferred", "uncertain", "verified", None}
OUTCOMES = {"serve": {"ace", "error", "in_play"}, "attack": {"kill", "error", "blocked", "in_play"},
            "block": {"point", "error", "in_play"}, "landing": {"in", "out", "net"}}
OTHER_OUTCOMES = {"error", "in_play"}
# every field is present, even when null (section 1)
ADDED = {(0, 2): {"actions": ["conf"]},   # fields added in a minor version: required from that version on
         (0, 3): {"match": ["source_match_id"], "actions": ["action_id"], "flights": ["action_id"],
                  "flags": ["action_id"]}}
CONF_PARTS = ("touch", "type", "name", "all")
FIELDS = {
    "header": ["schema_version", "beach_cv_commit", "created_at", "match_id", "mode", "review_status"],
    "match": ["match_id", "league_gender_year", "comp_l1", "comp_l2", "comp_l3", "date", "start_time", "venue",
              "court_number", "players", "final_set_scores", "video_continuity", "net_height_m", "video", "cuts_s",
              "calibrations", "precision", "quality"],
    "rallies": ["rally", "start_s", "end_s", "confidence", "source"],
    "actions": ["rally", "action", "type", "time_s", "team", "player", "player_conf", "outcome", "ball", "source",
                "players", "detail"],
    "flights": ["rally", "action", "frames_total", "frames_seen", "fit", "fit_err", "fit_px", "model", "path"],
    "flags": ["rally", "action", "reason", "detail", "resolved", "before", "after"],
}
PLAYER_FIELDS = ["x", "y", "x_err", "y_err", "vx", "vy", "v_conf", "id", "in_air", "detected"]


def rally_winner(actions):
    """The team ("A"/"B") that won a rally, from the first touch whose outcome ends it (as the review app and
    outcomes.py: a dig that doesn't save a kill can come after it); None if no touch says."""
    for a in actions:
        if a["type"] == "landing" or a["team"] not in ("A", "B"):
            continue
        if a["outcome"] in ("kill", "ace", "point"):
            return a["team"]
        if a["outcome"] in ("error", "blocked"):
            return "B" if a["team"] == "A" else "A"
    return None


def check_ids(data):
    """(v0.3) match_id is a random UUID; every action has its own action_id, and its flight carries the same one."""
    errors = []
    match_id = data["header"].get("match_id")
    try:
        good = uuid.UUID(str(match_id)).version == 4 and str(uuid.UUID(str(match_id))) == match_id
    except ValueError:
        good = False
    if not good:
        errors.append(f"match_id {match_id!r} isn't a random UUID")
    numbers = [a.get("action_id") for a in data["actions"]]
    bad = [n for n in numbers if type(n) is not int or n < 1]
    if bad:
        errors.append(f"{len(bad)} actions without a whole-number action_id")
    twice = [n for n, count in Counter(n for n in numbers if type(n) is int).items() if count > 1]
    if twice:
        errors.append(f"action_id used twice: {', '.join(map(str, sorted(twice)))}")
    id_at = {(a.get("rally"), a.get("action")): a.get("action_id") for a in data["actions"]}
    for fl in data["flights"]:
        key = (fl.get("rally"), fl.get("action"))
        if key in id_at and fl.get("action_id") != id_at[key]:
            errors.append(f"flight {key[0]}.{key[1]}: action_id {fl.get('action_id')} isn't its action's {id_at[key]}")
    return errors


def check(data):
    """(errors, warnings): lists of strings for an exchange file's data."""
    errors, warnings = [], []
    for section in ("header", "match", "rallies", "actions", "flights", "flags"):
        if section not in data:
            errors.append(f"no '{section}' section")
    if errors:
        return errors, warnings
    try:
        version = tuple(int(x) for x in str(data["header"].get("schema_version", "")).split(".")[:2])
    except ValueError:
        version = (-1, -1)
    need = {s: FIELDS[s] + [k for v, add in ADDED.items() if version >= v for k in add.get(s, [])] for s in FIELDS}
    for section in ("header", "match"):
        missing = [k for k in need[section] if k not in data[section]]
        if missing:
            errors.append(f"{section}: missing {', '.join(missing)}")
    for section in ("rallies", "actions", "flights", "flags"):
        for i, row in enumerate(data[section]):
            missing = [k for k in need[section] if k not in row]
            if missing:
                errors.append(f"{section}[{i}]: missing {', '.join(missing)}")

    # 1. the schema version and the match
    header, match = data["header"], data["match"]
    if str(header.get("schema_version", "")).split(".")[0] != SCHEMA_MAJOR:
        errors.append(f"schema_version {header.get('schema_version')}: this importer knows {SCHEMA_MAJOR}.x")
    if header.get("match_id") != match.get("match_id"):
        errors.append(f"header.match_id {header.get('match_id')} != match.match_id {match.get('match_id')}")

    if version >= (0, 3):
        errors += check_ids(data)

    # 3. the four player slots
    if sorted(match.get("players") or {}) != list(SLOTS):
        errors.append(f"match.players has {sorted(match.get('players') or {})}, not {', '.join(SLOTS)}")

    # 2. rallies and actions
    rallies = {r["rally"] for r in data["rallies"]}
    by_rally = {}
    for a in data["actions"]:
        if a["rally"] not in rallies:
            errors.append(f"action {a['rally']}.{a['action']}: no rally {a['rally']}")
        by_rally.setdefault(a["rally"], []).append(a)
    for rid in sorted(rallies):
        acts = sorted(by_rally.get(rid, []), key=lambda a: a["action"])
        where = f"rally {rid}"
        if [a["action"] for a in acts] != list(range(1, len(acts) + 1)):
            errors.append(f"{where}: action numbers aren't 1..{len(acts)}")
        landings = [a for a in acts if a["type"] == "landing"]
        if len(landings) != 1 or acts[-1]["type"] != "landing":
            errors.append(f"{where}: needs exactly one landing, as its last action")
        for a in acts:
            w = f"{where} action {a['action']}"
            if a["type"] not in TYPES:
                errors.append(f"{w}: type {a['type']!r}")
            if sorted(a.get("players") or {}) != list(SLOTS):
                errors.append(f"{w}: players has {sorted(a.get('players') or {})}")
            else:
                for slot, p in a["players"].items():
                    missing = [k for k in PLAYER_FIELDS if k not in p]
                    if missing:
                        errors.append(f"{w}: players.{slot} missing {', '.join(missing)}")
            if a["player"] is not None and a["player"] not in SLOTS:
                errors.append(f"{w}: player {a['player']!r}")
            if a["player_conf"] not in CONFS:
                errors.append(f"{w}: player_conf {a['player_conf']!r}")
            c = a.get("conf")
            if c is not None and (sorted(c) != sorted(CONF_PARTS)
                                  or any(not isinstance(c[k], (int, float)) or not 0 <= c[k] <= 1 for k in CONF_PARTS)):
                errors.append(f"{w}: conf {c!r} (null, or {', '.join(CONF_PARTS)} each 0-1)")
            if a["outcome"] is not None and a["outcome"] not in OUTCOMES.get(a["type"], OTHER_OUTCOMES):
                errors.append(f"{w}: outcome {a['outcome']!r} for a {a['type']}")
            if a["type"] != "landing" and a["team"] not in ("A", "B"):
                warnings.append(f"{w}: no team")
    flight_keys = {(f["rally"], f["action"]) for f in data["flights"]}
    for a in data["actions"]:
        if a["type"] != "landing" and (a["rally"], a["action"]) not in flight_keys:
            errors.append(f"rally {a['rally']} action {a['action']}: no flight")

    # 4. points from the actions vs the final set scores
    scores = match.get("final_set_scores")
    winners = Counter(rally_winner(sorted(by_rally.get(r, []), key=lambda a: a["action"])) for r in rallies)
    if winners[None]:
        warnings.append(f"{winners[None]} of {len(rallies)} rallies: no touch's outcome says who won")
    if scores:
        want = Counter(A=sum(s[0] for s in scores), B=sum(s[1] for s in scores))
        if (winners["A"], winners["B"]) != (want["A"], want["B"]):
            warnings.append(f"points from the actions A {winners['A']} B {winners['B']} != the final set scores' "
                            f"A {want['A']} B {want['B']}")
    return errors, warnings


def main():
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("file", type=Path)
    args = parser.parse_args()
    errors, warnings = check(json.loads(args.file.read_text(encoding="utf-8")))
    for e in errors:
        print(f"ERROR    {e}")
    for w in warnings:
        print(f"warning  {w}")
    print(f"{args.file.name}: {len(errors)} errors, {len(warnings)} warnings ->",
          "would not import" if errors else "would import" + (" with a warning flag" if warnings else ""))
    sys.exit(1 if errors else 0)


if __name__ == "__main__":
    main()