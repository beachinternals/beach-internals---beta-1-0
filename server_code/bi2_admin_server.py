# bi2_admin_server.py  (Anvil server module)
#
# Server functions for the BeachInternals 2.0 admin area.
# RULE: every function here must start with require_internals().
# That way, even if someone opens the form some other way, the server says no.

import anvil.server
import anvil.users


def require_internals():
  """Check the caller is logged in AND on the INTERNALS team.
  Returns the user row. Stops with PermissionDenied if not."""
  user = anvil.users.get_user()
  if not user:
    raise anvil.server.PermissionDenied("Please sign in to Beach Internals.")
  if user['team'] != "INTERNALS":
    raise anvil.server.PermissionDenied("BI 2.0 admin is only for the INTERNALS team.")
  return user


@anvil.server.callable
def bi2_check_access() -> str:
  """Called by the BI 2.0 admin form when it opens.
  Returns the signed-in user's email if they are allowed in."""
  user = require_internals()
  return user['email']


# ----------------------------------------------------------------------------
# Step 3: the manifest form
# The manifest is the small JSON file that tells beach-cv who played in a match.
# The rules for building and checking it live in BI2_manifest_checks (copied from
# beach-cv, never edited). Here we only gather the form answers and save the row.
# ----------------------------------------------------------------------------
import json
import uuid
from datetime import date as Date, datetime, timezone

import anvil
import anvil.media
from anvil.tables import app_tables

import BI2_manifest_checks as mc


def _jersey_text(value):
  """A jersey number as text, stripped. Empty or missing becomes None. "08" stays "08"."""
  if value is None:
    return None
  text = str(value).strip()
  return text if text else None


def _jersey_for_manifest(text):
  """beach-cv's manifest rules still want a whole number (0-99), so digits become an int ("07" -> 7).
  Anything else is passed on unchanged so check_manifest can say what is wrong with it.
  TODO: when beach-cv changes jersey to text, send the text as it is (see TODO.md)."""
  if text is not None and text.isascii() and text.isdigit():
    return int(text)
  return text


def _pair_name(player_one, player_two):
  """The default team name for a pair: their first names joined by a slash, e.g. "Monika/Lucie".
  None unless both players are known."""
  first, second = player_one.get("shortname"), player_two.get("shortname")
  return f"{first}/{second}" if first and second else None


def _same_name(one, two):
  """True if two team names are the same once spaces and upper/lower case are ignored."""
  return one is not None and two is not None and one.strip().lower() == two.strip().lower()


def _new_match_uuid():
  """A new random match id (a version 4 UUID, lower case with hyphens). It is made when a manifest is
  first saved, goes into the manifest JSON as "match_uuid", and beach-cv uses it as the match's id in
  its export (header.match_id and match.match_id)."""
  return str(uuid.uuid4())


def _is_uuid4(text):
  """True if text is a version 4 UUID written the usual way (lower case, with hyphens)."""
  try:
    return isinstance(text, str) and str(uuid.UUID(text)) == text and uuid.UUID(text).version == 4
  except ValueError:
    return False


def _match_id_in_export(row):
  """The match_id (a UUID) inside the beach-cv file stored on this row, or None."""
  if row['exchange_file'] is None:
    return None
  header = json.loads(row['exchange_file'].get_bytes().decode("utf-8")).get("header") or {}
  return header.get("match_id")


def _ensure_match_uuid(row):
  """Make sure a manifest row has a match_uuid, in the column AND in the manifest JSON, and return it.
  An older row gets one now; if its beach-cv file is already imported, that file's id is used, so the
  id never disagrees with the file."""
  match_uuid = row['match_uuid'] or _match_id_in_export(row) or _new_match_uuid()
  if row['match_uuid'] != match_uuid:
    row['match_uuid'] = match_uuid
  manifest = row['manifest']
  if manifest is not None and manifest.get("match_uuid") != match_uuid:
    row['manifest'] = dict(manifest, match_uuid=match_uuid)
  return match_uuid


def _blank_to_none(text):
  """Empty text becomes None (missing values are None, never "")."""
  text = (text or "").strip()
  return text if text else None


def _lgy_options():
  """All league|gender|year choices that have players in master_player, sorted."""
  found = set()
  for r in app_tables.master_player.search():
    if r['league'] and r['gender'] and r['year']:
      found.add(f"{r['league']}|{r['gender']}|{r['year']}")
  return sorted(found)


@anvil.server.callable
def bi2_get_lgy_options() -> list[str]:
  """The league|gender|year choices, taken from master_player. Example: 'NCAA|W|2027'"""
  require_internals()
  return _lgy_options()


@anvil.server.callable
def bi2_get_default_lgy() -> str | None:
  """The signed-in user's default league|gender|year (def_league, def_gender, def_year in the
  users table). None if any part is not set, or if there are no players for it in master_player
  (so the form never starts on a choice that isn't in its list)."""
  user = require_internals()
  parts = [user['def_league'], user['def_gender'], user['def_year']]
  if not all(parts):
    return None
  lgy = "|".join(str(part) for part in parts)
  return lgy if lgy in _lgy_options() else None


def _unique(values):
  """Drop None/blank and repeats, keep the order."""
  seen, out = set(), []
  for v in values:
    if v and v not in seen:
      seen.add(v)
      out.append(v)
  return out


@anvil.server.callable
def bi2_get_lookups(league: str) -> dict[str, list[str]]:
  """The drop-down choices that depend only on the league (same tables the 1.0 BTD import uses):
  comp_l1, comp_l3 and venues. Venues are in alphabetical order."""
  require_internals()
  comp_l1 = _unique(r['comp_l1'] for r in app_tables.league_comp_l1.search(league=league))
  # comp_l3 is found through the league's comp_l3_label in league_list
  labels = _unique(r['comp_l3_label'] for r in app_tables.league_list.search(league=league))
  comp_l3 = _unique(r['comp_l3'] for r in app_tables.league_comp_l3.search(comp_l3_label=labels[0])) if labels else []
  venues = sorted(_unique(r['venue_name'] for r in app_tables.venue.search(venue_league=league)),
                  key=lambda name: name.lower())
  return {"comp_l1": comp_l1, "comp_l3": comp_l3, "venues": venues}


@anvil.server.callable
def bi2_get_comp_l2(league: str, comp_l1: str | None) -> list[str]:
  """The comp_l2 choices for a league and its chosen comp_l1 (none until comp_l1 is chosen)."""
  require_internals()
  if not comp_l1:
    return []
  return _unique(r['comp_l2'] for r in app_tables.league_comp_l2.search(league=league, comp_l1=comp_l1))


@anvil.server.callable
def bi2_get_teams(lgy: str) -> list[str]:
  """The team names that have players in this league|gender|year."""
  require_internals()
  league, gender, year = lgy.split("|")
  teams = set()
  for r in app_tables.master_player.search(league=league, gender=gender, year=year):
    if r['team']:
      teams.add(r['team'])
  return sorted(teams)


@anvil.server.callable
def bi2_get_players(lgy: str, team: str) -> list[dict]:
  """The players on one team. Each is a dict with the player_id (player_uuid, e.g.
  PLYR-b87f8fa9), a label for the drop-down, the name, and the jersey number as text (or None)."""
  require_internals()
  league, gender, year = lgy.split("|")
  players = []
  for r in app_tables.master_player.search(league=league, gender=gender, year=year, team=team):
    if not r['player_uuid']:
      continue    # no player_id yet, so it can't be matched: leave it out
    name = r['fullname'] or r['shortname']
    number = r['number']
    jersey = _jersey_text(number)        # text as stored in master_player (keeps a leading zero, e.g. "08")
    # the label is the 1.0 style TEAM NUMBER SHORTNAME, e.g. "FSU 08 Julia"
    label = " ".join(str(part) for part in (r['team'], jersey, r['shortname'] or r['fullname']) if part)
    # sort by number as a NUMBER (4, 7, 08, 23), not as text ("23" would come before "4");
    # numbers that are not plain digits go last
    if jersey is not None and jersey.isascii() and jersey.isdigit():
      order = (0, int(jersey), label)
    else:
      order = (1, 0, label)
    players.append({"player_id": r['player_uuid'], "label": label, "name": name, "jersey": jersey,
                    "shortname": r['shortname'] or r['fullname'],     # the first name, used for the default team name
                    "_order": order})
  players.sort(key=lambda p: p["_order"])
  for p in players:
    del p["_order"]
  return players


@anvil.server.callable
def bi2_save_manifest(form: dict) -> dict:
  """Build the manifest from the form answers, check it, and save it in bi2_files.
  Errors stop the save. Warnings are saved with the row and shown to the user.
  Returns {"ok", "errors", "warnings", "match_name", "replaced"}."""
  user = require_internals()

  # 1. Read the answers (blank text -> None)
  league, gender, year = form["lgy"].split("|")
  try:
    scores = mc.parse_scores(form.get("scores_text"))
  except ValueError as e:
    return {"ok": False, "errors": [f"final set scores: {e}"], "warnings": [],
            "match_name": None, "replaced": False}
  date_obj = form.get("date")                     # a date, or None
  date_iso = date_obj.isoformat() if date_obj else None
  # The jersey worn in the video, as text, per slot. It starts from master_player.number but can be different.
  jerseys = {slot: _jersey_text(p.get("jersey")) for slot, p in form["players"].items()}
  # The players as the manifest rules want them (jersey as a number for now)
  players = {slot: dict(p, jersey=_jersey_for_manifest(jerseys[slot])) for slot, p in form["players"].items()}

  # 2. The short name: use the one typed, else suggest one from the date and last names
  name = _blank_to_none(form.get("match_name"))
  if name is None:
    def last(slot):
      return (players[slot].get("name") or slot).split()[-1]
    name = mc.make_short_name(date_iso or "no-date",
                              f"{last('A1')}-{last('A2')}", f"{last('B1')}-{last('B2')}")

  # 2b. The team names written to the manifest ("teams": {"A": ..., "B": ...}). The school is NOT the team
  #     name: in an inter-squad match both sides are the same school. The name is what was typed, else the
  #     pair's first names ("Monika/Lucie"). The two names must be different.
  team_names = {
    "A": _blank_to_none(form.get("team_a_name")) or _pair_name(players["A1"], players["A2"]),
    "B": _blank_to_none(form.get("team_b_name")) or _pair_name(players["B1"], players["B2"]),
  }

  # 3. Build and check, using beach-cv's own rules
  row = app_tables.bi2_files.get(match_name=name)       # an earlier save of this same manifest, if any
  manifest = mc.build_manifest(
    name, league, gender, year,
    _blank_to_none(form.get("comp_l1")), _blank_to_none(form.get("comp_l2")),
    _blank_to_none(form.get("comp_l3")),
    date_iso, _blank_to_none(form.get("start_time")), _blank_to_none(form.get("venue")),
    team_names["A"], team_names["B"], players, scores,
    form.get("video_continuity"), _blank_to_none(form.get("video_filename")))
  # the match id: made now, and kept when the same manifest is saved again (beach-cv uses it for the whole match)
  match_uuid = (row['match_uuid'] if row is not None else None) or _new_match_uuid()
  manifest["match_uuid"] = match_uuid
  errors, warnings = mc.check_manifest(manifest)
  for team, team_name in team_names.items():
    if team_name is None:
      errors.append(f"team {team} name: missing (it starts as the pair's first names once both players are picked)")
  if _same_name(team_names["A"], team_names["B"]):
    errors.append(f"team A and team B are both called '{team_names['A']}': the two team names must be "
                  f"different (for an inter-squad match, use the pairs' names)")

  # 4. Never replace a match that already has an imported beach-cv file
  if row is not None and row['exchange_file'] is not None:
    errors.append(f"'{name}' already has a beach-cv file imported, so its manifest can't be replaced")
  if errors:
    return {"ok": False, "errors": errors, "warnings": warnings,
            "match_name": name, "replaced": False}

  # 5. Save (add a row, or update the existing manifest-only row)
  values = dict(
    match_name=name, match_uuid=match_uuid, league=league, gender=gender, year=year,
    comp_l1=manifest["comp_l1"], comp_l2=manifest["comp_l2"], comp_l3=manifest["comp_l3"],
    date=date_obj, start_time=manifest["start_time"], venue=manifest["venue"],
    team=user['team'],                        # the owner: the logged-in user's team
    team_a=form.get("team_a"), team_b=form.get("team_b"),
    player_a1=players["A1"]["player_id"], player_a2=players["A2"]["player_id"],
    player_b1=players["B1"]["player_id"], player_b2=players["B2"]["player_id"],
    jersey_a1=jerseys["A1"], jersey_a2=jerseys["A2"], jersey_b1=jerseys["B1"], jersey_b2=jerseys["B2"],
    video_filename=manifest["video"]["filename"],
    manifest=manifest, manifest_warnings=warnings,
    manifest_created=datetime.now(timezone.utc))
  replaced = row is not None
  if row is None:
    row = app_tables.bi2_files.add_row(match_name=name)
  for column, value in values.items():
    row[column] = value
  return {"ok": True, "errors": [], "warnings": warnings,
          "match_name": name, "replaced": replaced}


@anvil.server.callable
def bi2_get_manifest_file(match_name: str) -> anvil.Media:
  """The saved manifest as a .json file, ready to download and give to beach-cv."""
  require_internals()
  row = app_tables.bi2_files.get(match_name=match_name)
  if row is None or row['manifest'] is None:
    raise anvil.server.PermissionDenied("No manifest saved with that name.")
  _ensure_match_uuid(row)              # an older manifest without a match_uuid gets one now
  text = json.dumps(row['manifest'], indent=2)
  return anvil.BlobMedia("application/json", text.encode("utf-8"), name=f"{match_name}.json")


# ----------------------------------------------------------------------------
# Step 4: import the JSON file that beach-cv exports (format version 0.3)
# The checks live in Bi2_exchange_checks (copied from beach-cv, never edited).
# The file is stored on the bi2_files row of the manifest it belongs to; the link
# is the file's match.source_match_id, which beach-cv copies from the manifest name.
# ----------------------------------------------------------------------------
import Bi2_exchange_checks as ex

# TRANSITION SETTING. Until beach-cv uses the manifest's match_uuid as the export's match_id, every file it
# makes carries its OWN id, which never equals the manifest's. While this is False, a file that is linked to
# its manifest by NAME is accepted anyway (with a note), and the manifest takes the file's id from then on.
# When beach-cv has been changed (see TODO.md), set this to True: then a file linked by name whose id differs
# from the manifest's is refused, because it means the file came from a different manifest.
REFUSE_IF_MATCH_UUID_DIFFERS = False


def judge_uuid_link(manifest_uuid, file_uuid, strict):
  """For a file that was linked to its manifest by NAME: (error, warning), either of which may be None.
  Nothing to say if the manifest has no id yet (it will take the file's) or the ids agree."""
  if not manifest_uuid or manifest_uuid == file_uuid:
    return None, None
  if strict:
    return (f"the file's match_id {file_uuid} is not this manifest's match_uuid {manifest_uuid}: the file was "
            f"exported from a different manifest, or the manifest was made again after the export. "
            f"Export again from beach-cv using this manifest", None)
  return None, (f"the file's match_id {file_uuid} is not the manifest's match_uuid {manifest_uuid} (beach-cv is "
                f"not using the manifest's id yet); they were linked by name, and the manifest now uses the file's id")


def _result(ok, errors, warnings=None, match_name=None, needs_confirm=False, replaced=False):
  """The answer sent back to the form."""
  return {"ok": ok, "errors": errors, "warnings": warnings or [], "match_name": match_name,
          "needs_confirm": needs_confirm, "replaced": replaced}


@anvil.server.callable
def bi2_import_exchange(file: anvil.Media, replace: bool = False) -> dict:
  """Check a beach-cv export and, if it has no errors, store it on its manifest's row.
  Errors stop the import. Warnings import, with exchange_status = 'warnings'.
  If the match already has an export stored, nothing is replaced unless replace=True;
  the answer then has needs_confirm=True so the form can ask the user."""
  require_internals()

  # 1. Read the file. Anything that isn't a JSON object is a user problem, not a crash.
  raw = file.get_bytes()
  try:
    data = json.loads(raw.decode("utf-8"))
  except (UnicodeDecodeError, json.JSONDecodeError) as e:
    return _result(False, [f"this isn't a readable JSON file: {e}"])
  if not isinstance(data, dict):
    return _result(False, ["the JSON file should be one object with header, match, rallies, ..."])

  # 2. beach-cv's own checks. On a badly broken file they can stumble on a missing
  #    piece, so that case is reported as a problem with the file.
  try:
    errors, warnings = ex.check(data)
  except (KeyError, TypeError, AttributeError) as e:
    return _result(False, [f"the file's structure is damaged ({type(e).__name__}: {e})"])

  # 3. Which manifest does it belong to? First by the match id (the manifest's match_uuid is what
  #    beach-cv uses as match_id), then by the short name in source_match_id (older files).
  match = data.get("match")
  header = data.get("header") or {}
  file_uuid = header.get("match_id")
  source_name = match.get("source_match_id") if isinstance(match, dict) else None
  row = app_tables.bi2_files.get(match_uuid=file_uuid) if isinstance(file_uuid, str) and file_uuid else None
  found_by = "match_uuid"
  if row is None and source_name:
    row = app_tables.bi2_files.get(match_name=source_name)
    found_by = "name"
  name = row['match_name'] if row is not None else source_name
  if row is None:
    errors.append("no manifest belongs to this file: none has match_uuid " + str(file_uuid) +
                  (f" and none is named '{source_name}'" if source_name else "") +
                  " - make the manifest first (New Match Manifest), and give it to beach-cv")
  else:
    if found_by == "name":
      id_error, id_warning = judge_uuid_link(row['match_uuid'], file_uuid, REFUSE_IF_MATCH_UUID_DIFFERS)
      if id_error:
        errors.append(id_error)
      if id_warning:
        warnings.append(id_warning)
    if found_by == "match_uuid" and source_name and source_name != row['match_name']:
      warnings.append(f"the file's source_match_id '{source_name}' is not the manifest's name "
                      f"'{row['match_name']}'; they were linked by match_uuid")
    # The players in the file must be the ones in the manifest (matched by player_id, never name)
    saved = {"A1": row['player_a1'], "A2": row['player_a2'], "B1": row['player_b1'], "B2": row['player_b2']}
    for slot, expected in saved.items():
      player = (match.get("players") or {}).get(slot)
      found = player.get("player_id") if isinstance(player, dict) else None
      if found is None:
        warnings.append(f"{slot}: the file has no player_id (the manifest has {expected})")
      elif found != expected:
        errors.append(f"{slot}: the file has player_id {found} but the manifest has {expected}")
  if errors:
    return _result(False, errors, warnings, name)

  # 4. Already imported? Ask before replacing.
  assert row is not None and name is not None
  replaced = row['exchange_file'] is not None
  if replaced and not replace:
    return _result(False, [], warnings, name, needs_confirm=True)

  # 5. Store the original file untouched, plus its status. A manifest that had no match_uuid yet
  #    takes the file's id, so from now on they are linked by it.
  if found_by == "name" and row['match_uuid'] != file_uuid:
    row['match_uuid'] = file_uuid
    if row['manifest'] is not None:
      row['manifest'] = dict(row['manifest'], match_uuid=file_uuid)
  row['exchange_file'] = anvil.BlobMedia("application/json", raw, name=f"{name}_bi2.json")
  row['exchange_status'] = "warnings" if warnings else "ok"
  row['exchange_warnings'] = warnings
  row['exchange_beach_cv_commit'] = data["header"].get("beach_cv_commit")
  row['exchange_imported'] = datetime.now(timezone.utc)
  return _result(True, [], warnings, name, replaced=replaced)
