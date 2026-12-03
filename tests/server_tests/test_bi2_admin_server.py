# Tests for the BI 2.0 admin access check.
# Rule being tested: only a logged-in user whose team is INTERNALS gets in.
import anvil.server
import anvil.users
import pytest
from anvil.tables import app_tables


def _login(email, team):
  """Make a user row with the given team and log them in."""
  user = app_tables.users.add_row(email=email, enabled=True, team=team)
  anvil.users.force_login(user)
  return user


def test_no_user_is_refused():
  anvil.users.logout()
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call('bi2_check_access')


def test_other_team_is_refused():
  _login("coach@example.com", "SOMEOTHERTEAM")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call('bi2_check_access')


def test_team_with_no_value_is_refused():
  _login("noteam@example.com", None)
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call('bi2_check_access')


def test_team_name_must_match_exactly():
  _login("lower@example.com", "internals")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call('bi2_check_access')


def test_internals_is_allowed():
  _login("admin@example.com", "INTERNALS")
  assert anvil.server.call('bi2_check_access') == "admin@example.com"


# ---------------------------------------------------------------------------
# Step 3: manifest functions
# ---------------------------------------------------------------------------
import json
from datetime import date

import anvil
from Beach_Internals_Application import bi2_admin_server  # noqa: F401  (registers the callables)


def _admin():
  return _login(f"admin{len(list(app_tables.users.search()))}@example.com", "INTERNALS")


def _form(**changes):
  """A good form answer. Tests change one thing at a time."""
  form = {
    "lgy": "NCAA|W|2027", "comp_l1": "", "comp_l2": "  ", "comp_l3": "",
    "date": date(2026, 10, 17), "start_time": "", "venue": "",
    "team_a": "TeamA", "team_b": "TeamB",                       # the schools
    "team_a_name": "Ann/Amy", "team_b_name": "Bea/Bo",           # the team names in the manifest
    "players": {
      "A1": {"player_id": "PLYR-a1", "name": "Ann Aa", "jersey": "1", "shortname": "Ann"},
      "A2": {"player_id": "PLYR-a2", "name": "Amy Ab", "jersey": "2", "shortname": "Amy"},
      "B1": {"player_id": "PLYR-b1", "name": "Bea Ba", "jersey": "1", "shortname": "Bea"},
      "B2": {"player_id": "PLYR-b2", "name": "Bo Bb", "jersey": "2", "shortname": "Bo"},
    },
    "scores_text": "21-17, 18-21, 15-12", "video_continuity": "raw",
    "video_filename": "m1.mp4", "match_name": "test-match-1",
  }
  form.update(changes)
  return form


def test_manifest_functions_refuse_other_teams():
  _login("other2@example.com", "SOMEOTHERTEAM")
  for name, args in [("bi2_get_lgy_options", ()), ("bi2_get_teams", ("NCAA|W|2027",)),
                     ("bi2_get_players", ("NCAA|W|2027", "T")), ("bi2_save_manifest", (_form(),)),
                     ("bi2_get_manifest_file", ("x",))]:
    with pytest.raises(anvil.server.PermissionDenied):
      anvil.server.call(name, *args)
  assert app_tables.bi2_files.get(match_name="test-match-1") is None


def test_good_manifest_is_saved_with_none_for_blanks():
  _admin()
  result = anvil.server.call("bi2_save_manifest", _form())
  assert result["ok"] and result["errors"] == []
  row = app_tables.bi2_files.get(match_name="test-match-1")
  assert row["player_a1"] == "PLYR-a1" and row["league"] == "NCAA"
  assert row["comp_l1"] is None and row["comp_l2"] is None and row["venue"] is None
  assert row["start_time"] is None
  m = row["manifest"]
  assert m["league_gender_year"] == "NCAA|W|2027" and m["net_height_m"] == 2.24
  assert m["final_set_scores"] == [[21, 17], [18, 21], [15, 12]]
  assert m["players"]["B2"]["player_id"] == "PLYR-b2"


def test_unknown_score_is_saved_as_none_with_a_warning():
  _admin()
  result = anvil.server.call("bi2_save_manifest", _form(match_name="test-noscore", scores_text=""))
  assert result["ok"] and result["warnings"]
  row = app_tables.bi2_files.get(match_name="test-noscore")
  assert row["manifest"]["final_set_scores"] is None


def test_bad_input_is_not_saved():
  _admin()
  players = _form()["players"]
  same_player = dict(players, B2=dict(players["A1"]))
  bad = [
    ("t-badscore", _form(match_name="t-badscore", scores_text="21-20")),
    ("t-garbage", _form(match_name="t-garbage", scores_text="hello")),
    ("t-dup", _form(match_name="t-dup", players=same_player)),
    ("t-nodate", _form(match_name="t-nodate", date=None)),
    ("t-novideo", _form(match_name="t-novideo", video_filename="")),
    ("t-nocont", _form(match_name="t-nocont", video_continuity=None)),
    ("t-badtime", _form(match_name="t-badtime", start_time="25:99")),
    ("bad name!", _form(match_name="bad name!")),
  ]
  for name, form in bad:
    result = anvil.server.call("bi2_save_manifest", form)
    assert not result["ok"] and result["errors"], name
    assert app_tables.bi2_files.get(match_name=name) is None, name


def test_missing_player_is_an_error_not_a_crash():
  _admin()
  players = _form()["players"]
  players["A2"] = {"player_id": None, "name": None, "jersey": None}
  result = anvil.server.call("bi2_save_manifest", _form(match_name="t-noplayer", players=players))
  assert not result["ok"]
  assert any("A2" in e for e in result["errors"])


def test_saving_again_replaces_unless_an_export_is_attached():
  _admin()
  anvil.server.call("bi2_save_manifest", _form(match_name="t-redo"))
  again = anvil.server.call("bi2_save_manifest", _form(match_name="t-redo", venue="Pier"))
  assert again["ok"] and again["replaced"]
  assert len(list(app_tables.bi2_files.search(match_name="t-redo"))) == 1
  row = app_tables.bi2_files.get(match_name="t-redo")
  assert row["venue"] == "Pier"
  row["exchange_file"] = anvil.BlobMedia("application/json", b"{}", name="x.json")
  refused = anvil.server.call("bi2_save_manifest", _form(match_name="t-redo", venue="Other"))
  assert not refused["ok"]
  assert app_tables.bi2_files.get(match_name="t-redo")["venue"] == "Pier"


def test_download_gives_the_saved_manifest():
  _admin()
  anvil.server.call("bi2_save_manifest", _form(match_name="t-dl"))
  media = anvil.server.call("bi2_get_manifest_file", "t-dl")
  assert media.name == "t-dl.json"
  assert json.loads(media.get_bytes())["match_id"] == "t-dl"


def test_players_and_teams_come_from_master_player():
  _admin()
  app_tables.master_player.add_row(league="TL", gender="W", year="2030", team="T1", number="7",
                                   fullname="Zed Zz", shortname="Z", player_uuid="PLYR-zz")
  app_tables.master_player.add_row(league="TL", gender="W", year="2030", team="T1", number="8",
                                   fullname="No Uuid", shortname="N", player_uuid=None)
  app_tables.master_player.add_row(league="TL", gender="W", year="2030", team="T1", number="x",
                                   fullname="Odd Number", shortname="O", player_uuid="PLYR-oo")
  assert "TL|W|2030" in anvil.server.call("bi2_get_lgy_options")
  assert anvil.server.call("bi2_get_teams", "TL|W|2030") == ["T1"]
  players = anvil.server.call("bi2_get_players", "TL|W|2030", "T1")
  assert {p["player_id"] for p in players} == {"PLYR-zz", "PLYR-oo"}   # the one with no uuid is left out
  by_id = {p["player_id"]: p for p in players}
  assert by_id["PLYR-zz"]["jersey"] == "7"
  assert by_id["PLYR-oo"]["jersey"] == "x"          # shown as it is in master_player, so the user sees it and fixes it


# ---------------------------------------------------------------------------
# Step 4: importing the beach-cv export
# ---------------------------------------------------------------------------
import copy
import uuid

PLAYER_FIELDS = ["x", "y", "x_err", "y_err", "vx", "vy", "v_conf", "id", "in_air", "detected"]


def _exchange(source_match_id="test-match-1"):
  """The smallest valid v0.3 export: one rally, a serve (an ace by A1) and its landing."""
  slots = ("A1", "A2", "B1", "B2")
  ids = {"A1": "PLYR-a1", "A2": "PLYR-a2", "B1": "PLYR-b1", "B2": "PLYR-b2"}
  tracked = {s: {k: None for k in PLAYER_FIELDS} for s in slots}

  def action(n, type_, team, player, outcome):
    return {"rally": 1, "action": n, "action_id": n, "type": type_, "time_s": float(n), "team": team,
            "player": player, "player_conf": None, "conf": None, "outcome": outcome, "ball": None,
            "source": "test", "players": copy.deepcopy(tracked), "detail": None}

  return {
    "header": {"schema_version": "0.3", "beach_cv_commit": "abc1234", "created_at": "2026-12-02T10:00:00",
               "match_id": str(uuid.uuid4()), "mode": "test", "review_status": "reviewed"},
    "match": {"match_id": None, "source_match_id": source_match_id, "league_gender_year": "NCAA|W|2027",
              "comp_l1": None, "comp_l2": None, "comp_l3": None, "date": "2026-10-17", "start_time": None,
              "venue": None, "court_number": None,
              "players": {s: {"player_id": ids[s], "name": s, "jersey": 1} for s in slots},
              "final_set_scores": None, "video_continuity": "raw", "net_height_m": 2.24, "video": {},
              "cuts_s": None, "calibrations": None, "precision": None, "quality": None},
    "rallies": [{"rally": 1, "start_s": 0.0, "end_s": 3.0, "confidence": None, "source": "test"}],
    "actions": [action(1, "serve", "A", "A1", "ace"), action(2, "landing", None, None, "in")],
    "flights": [{"rally": 1, "action": 1, "action_id": 1, "frames_total": 10, "frames_seen": 9, "fit": None,
                 "fit_err": None, "fit_px": None, "model": None, "path": []}],
    "flags": [],
  }


def _file(data, name="x_bi2.json"):
  text = data if isinstance(data, str) else json.dumps(data)
  return anvil.BlobMedia("application/json", text.encode("utf-8"), name=name)


def _with_manifest(name):
  """Log in as admin and save a manifest called `name`, so there is a row to import into."""
  _admin()
  assert anvil.server.call("bi2_save_manifest", _form(match_name=name))["ok"]
  return name


def _good_export(name):
  data = _exchange(name)
  data["match"]["match_id"] = data["header"]["match_id"]
  return data


def test_the_sample_export_itself_is_valid():
  """Guards the tests below: beach-cv's own checker must find no errors in my sample."""
  import Beach_Internals_Application.Bi2_exchange_checks as ex_checks
  data = _good_export("test-match-1")
  assert ex_checks.check(data) == ([], [])


def test_import_refused_for_other_teams():
  _login("other3@example.com", "SOMEOTHERTEAM")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_import_exchange", _file({}))


def test_good_export_is_stored_unchanged_on_its_manifest():
  name = _with_manifest("imp-good")
  data = _good_export(name)
  media = _file(data)
  result = anvil.server.call("bi2_import_exchange", media)
  assert result["ok"] and result["errors"] == [] and not result["replaced"]
  row = app_tables.bi2_files.get(match_name=name)
  assert row["exchange_status"] == "ok" and row["exchange_warnings"] == []
  assert row["exchange_beach_cv_commit"] == "abc1234" and row["exchange_imported"] is not None
  assert row["exchange_file"].get_bytes() == media.get_bytes()
  assert row["exchange_file"].name == "imp-good_bi2.json"


def test_unreadable_files_are_refused_not_crashes():
  name = _with_manifest("imp-bad")
  for bad in ["not json at all", "[1, 2]", "{}", b"\xff\xfe\x00"]:
    media = anvil.BlobMedia("application/json", bad if isinstance(bad, bytes) else bad.encode(), name="b.json")
    result = anvil.server.call("bi2_import_exchange", media)
    assert not result["ok"] and result["errors"], bad
  assert app_tables.bi2_files.get(match_name=name)["exchange_file"] is None


def test_damaged_structure_is_refused_not_crashes():
  name = _with_manifest("imp-damaged")
  data = _good_export(name)
  del data["actions"][0]["rally"]            # an action row missing a field
  result = anvil.server.call("bi2_import_exchange", _file(data))
  assert not result["ok"] and result["errors"]
  assert app_tables.bi2_files.get(match_name=name)["exchange_file"] is None


def test_checker_errors_block_the_import():
  name = _with_manifest("imp-checker")
  data = _good_export(name)
  data["actions"][0]["type"] = "tickle"
  result = anvil.server.call("bi2_import_exchange", _file(data))
  assert not result["ok"] and any("tickle" in e for e in result["errors"])
  assert app_tables.bi2_files.get(match_name=name)["exchange_file"] is None


def test_needs_a_matching_manifest():
  _admin()
  for source in ["no-such-manifest", None, ""]:
    data = _good_export("x")
    data["match"]["source_match_id"] = source
    result = anvil.server.call("bi2_import_exchange", _file(data))
    assert not result["ok"] and result["errors"], source
  assert app_tables.bi2_files.get(match_name="no-such-manifest") is None


def test_players_must_match_the_manifest_by_player_id():
  name = _with_manifest("imp-players")
  data = _good_export(name)
  data["match"]["players"]["B2"]["player_id"] = "PLYR-someone-else"
  data["match"]["players"]["B2"]["name"] = "Bo Bb"          # same name, different id: still a mismatch
  result = anvil.server.call("bi2_import_exchange", _file(data))
  assert not result["ok"] and any("B2" in e for e in result["errors"])
  assert app_tables.bi2_files.get(match_name=name)["exchange_file"] is None


def test_missing_player_id_in_file_imports_with_a_warning():
  name = _with_manifest("imp-warn")
  data = _good_export(name)
  data["match"]["players"]["A2"]["player_id"] = None
  result = anvil.server.call("bi2_import_exchange", _file(data))
  assert result["ok"] and any("A2" in w for w in result["warnings"])
  row = app_tables.bi2_files.get(match_name=name)
  assert row["exchange_status"] == "warnings" and row["exchange_warnings"]


def test_reimport_asks_first_then_replaces():
  name = _with_manifest("imp-twice")
  first = _file(_good_export(name))
  assert anvil.server.call("bi2_import_exchange", first)["ok"]
  second_data = _good_export(name)
  second_data["header"]["beach_cv_commit"] = "second"
  second = _file(second_data)
  asked = anvil.server.call("bi2_import_exchange", second)
  assert not asked["ok"] and asked["needs_confirm"] and asked["errors"] == []
  row = app_tables.bi2_files.get(match_name=name)
  assert row["exchange_beach_cv_commit"] == "abc1234"       # nothing changed yet
  done = anvil.server.call("bi2_import_exchange", second, True)
  assert done["ok"] and done["replaced"]
  assert app_tables.bi2_files.get(match_name=name)["exchange_beach_cv_commit"] == "second"


# ---------------------------------------------------------------------------
# Drop-down lookups: comp levels and venues depend on the league
# ---------------------------------------------------------------------------
def _seed_lookups():
  app_tables.league_list.add_row(league="LK1", comp_l3_label="LK1-L3")
  for c in ["Pro", "Amateur", "Pro"]:                       # a repeat on purpose
    app_tables.league_comp_l1.add_row(league="LK1", comp_l1=c)
  app_tables.league_comp_l1.add_row(league="OTHERLEAGUE", comp_l1="Elsewhere")
  app_tables.league_comp_l2.add_row(league="LK1", comp_l1="Pro", comp_l2="Open")
  app_tables.league_comp_l2.add_row(league="LK1", comp_l1="Pro", comp_l2="Masters")
  app_tables.league_comp_l2.add_row(league="LK1", comp_l1="Amateur", comp_l2="Rec")
  app_tables.league_comp_l3.add_row(comp_l3_label="LK1-L3", comp_l3="Round 1")
  app_tables.league_comp_l3.add_row(comp_l3_label="SOMEONE-ELSES", comp_l3="Final")
  for v in ["zebra Beach", "Alpha Beach", "bravo Beach"]:
    app_tables.venue.add_row(venue_league="LK1", venue_name=v)
  app_tables.venue.add_row(venue_league="OTHERLEAGUE", venue_name="Not Mine")


def test_lookups_follow_the_league_and_venues_are_alphabetical():
  _admin()
  _seed_lookups()
  got = anvil.server.call("bi2_get_lookups", "LK1")
  assert sorted(got["comp_l1"]) == ["Amateur", "Pro"]               # no repeat, no other league
  assert got["comp_l3"] == ["Round 1"]                              # found through the league's label
  assert got["venues"] == ["Alpha Beach", "bravo Beach", "zebra Beach"]   # A-Z, ignoring case


def test_lookups_for_an_unknown_league_are_empty_not_a_crash():
  _admin()
  got = anvil.server.call("bi2_get_lookups", "NO-SUCH-LEAGUE")
  assert got == {"comp_l1": [], "comp_l3": [], "venues": []}


def test_comp_l2_depends_on_comp_l1():
  _admin()
  _seed_lookups()
  assert sorted(anvil.server.call("bi2_get_comp_l2", "LK1", "Pro")) == ["Masters", "Open"]
  assert anvil.server.call("bi2_get_comp_l2", "LK1", "Amateur") == ["Rec"]
  assert anvil.server.call("bi2_get_comp_l2", "LK1", None) == []
  assert anvil.server.call("bi2_get_comp_l2", "LK1", "") == []


def test_lookups_refuse_other_teams():
  _login("other4@example.com", "SOMEOTHERTEAM")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_get_lookups", "LK1")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_get_comp_l2", "LK1", "Pro")


def test_a_chosen_comp_level_and_venue_are_saved_in_the_manifest():
  _admin()
  result = anvil.server.call("bi2_save_manifest", _form(
    match_name="t-lookups", comp_l1="Pro", comp_l2="Open", comp_l3="Round 1", venue="Alpha Beach"))
  assert result["ok"]
  row = app_tables.bi2_files.get(match_name="t-lookups")
  assert (row["comp_l1"], row["comp_l2"], row["comp_l3"], row["venue"]) == ("Pro", "Open", "Round 1", "Alpha Beach")
  assert row["manifest"]["comp_l2"] == "Open" and row["manifest"]["venue"] == "Alpha Beach"


# ---------------------------------------------------------------------------
# The default league | gender | year comes from the user's row
# ---------------------------------------------------------------------------
def _admin_with_defaults(league, gender, year):
  user = _admin()
  user["def_league"], user["def_gender"], user["def_year"] = league, gender, year
  return user


def test_default_lgy_comes_from_the_users_row():
  app_tables.master_player.add_row(league="DL", gender="M", year="2031", team="T", player_uuid="PLYR-dl")
  _admin_with_defaults("DL", "M", "2031")
  assert anvil.server.call("bi2_get_default_lgy") == "DL|M|2031"


def test_default_lgy_is_none_when_not_set_or_not_in_the_list():
  _admin_with_defaults(None, None, None)
  assert anvil.server.call("bi2_get_default_lgy") is None
  _admin_with_defaults("DL", None, "2031")                       # only part of it set
  assert anvil.server.call("bi2_get_default_lgy") is None
  _admin_with_defaults("NOSUCH", "W", "1999")                    # no players for it
  assert anvil.server.call("bi2_get_default_lgy") is None


def test_default_lgy_refused_for_other_teams():
  _login("other5@example.com", "SOMEOTHERTEAM")
  with pytest.raises(anvil.server.PermissionDenied):
    anvil.server.call("bi2_get_default_lgy")


# ---------------------------------------------------------------------------
# Owner team and the jersey numbers worn in the video
# ---------------------------------------------------------------------------
def _players_with_jerseys(a1, a2, b1, b2):
  players = _form()["players"]
  for slot, jersey in zip(("A1", "A2", "B1", "B2"), (a1, a2, b1, b2)):
    players[slot] = dict(players[slot], jersey=jersey)
  return players


def test_owner_team_is_the_logged_in_users_team():
  _admin()                                         # team INTERNALS
  anvil.server.call("bi2_save_manifest", _form(match_name="t-owner"))
  assert app_tables.bi2_files.get(match_name="t-owner")["team"] == "INTERNALS"


def test_owner_team_comes_from_the_user_not_from_the_form():
  _admin()
  anvil.server.call("bi2_save_manifest", _form(match_name="t-owner2", team="FAU", team_a="FAU", team_b="X"))
  row = app_tables.bi2_files.get(match_name="t-owner2")
  assert row["team"] == "INTERNALS"                # a team sent by the form is ignored
  assert row["team_a"] == "FAU"                    # the schools are separate columns


def test_jersey_numbers_are_saved_as_text_exactly_as_entered():
  _admin()
  players = _players_with_jerseys("07", "23", "7", "0")      # "07" and "7" are on different teams: fine
  result = anvil.server.call("bi2_save_manifest", _form(match_name="t-jersey", players=players))
  assert result["ok"], result["errors"]
  row = app_tables.bi2_files.get(match_name="t-jersey")
  assert (row["jersey_a1"], row["jersey_a2"], row["jersey_b1"], row["jersey_b2"]) == ("07", "23", "7", "0")
  assert row["manifest"]["players"]["A1"]["jersey"] == 7     # beach-cv still wants a number for now
  assert row["manifest"]["players"]["B2"]["jersey"] == 0


def test_a_jersey_different_from_the_master_list_is_kept():
  _admin()
  app_tables.master_player.add_row(league="JL", gender="W", year="2032", team="T", number="08",
                                   fullname="Jay Jj", shortname="Jay", player_uuid="PLYR-a1")
  listed = anvil.server.call("bi2_get_players", "JL|W|2032", "T")[0]
  assert listed["jersey"] == "08"                            # the default offered to the user
  players = _players_with_jerseys("14", "2", "1", "2")       # she wore 14 that day
  anvil.server.call("bi2_save_manifest", _form(match_name="t-diff", players=players))
  assert app_tables.bi2_files.get(match_name="t-diff")["jersey_a1"] == "14"


def test_bad_jerseys_are_refused_and_nothing_is_saved():
  _admin()
  cases = {
    "t-j-letter": _players_with_jerseys("A", "2", "1", "2"),
    "t-j-big": _players_with_jerseys("100", "2", "1", "2"),
    "t-j-blank": _players_with_jerseys("", "2", "1", "2"),
    "t-j-none": _players_with_jerseys(None, "2", "1", "2"),
    "t-j-same": _players_with_jerseys("07", "7", "1", "2"),   # "07" and "7" are the same number on a team
  }
  for name, players in cases.items():
    result = anvil.server.call("bi2_save_manifest", _form(match_name=name, players=players))
    assert not result["ok"] and any("A1" in e or "team A" in e for e in result["errors"]), name
    assert app_tables.bi2_files.get(match_name=name) is None, name


def test_saving_again_updates_the_jerseys():
  _admin()
  anvil.server.call("bi2_save_manifest", _form(match_name="t-j-redo"))
  anvil.server.call("bi2_save_manifest", _form(match_name="t-j-redo", players=_players_with_jerseys("9", "2", "1", "2")))
  assert app_tables.bi2_files.get(match_name="t-j-redo")["jersey_a1"] == "9"


def test_players_are_listed_as_team_number_shortname_in_number_order():
  _admin()
  for number, short, uuid in [("23", "Cc", "PLYR-o3"), ("4", "Aa", "PLYR-o1"), ("08", "Dd", "PLYR-o4"),
                              ("7", "Bb", "PLYR-o2"), ("x", "Zz", "PLYR-o5"), (None, "Yy", "PLYR-o6")]:
    app_tables.master_player.add_row(league="OL", gender="W", year="2033", team="TOP", number=number,
                                     fullname=f"Full {short}", shortname=short, player_uuid=uuid)
  players = anvil.server.call("bi2_get_players", "OL|W|2033", "TOP")
  labels = [p["label"] for p in players]
  assert labels[:4] == ["TOP 4 Aa", "TOP 7 Bb", "TOP 08 Dd", "TOP 23 Cc"]      # by number, as a number
  assert set(labels[4:]) == {"TOP x Zz", "TOP Yy"}                              # no usable number: last
  assert [p["jersey"] for p in players][:4] == ["4", "7", "08", "23"]
  assert players[0]["name"] == "Full Aa"                 # the full name is still sent for the manifest
  assert all(set(p) == {"player_id", "label", "name", "jersey", "shortname"} for p in players)
  assert players[0]["shortname"] == "Aa"                   # the first name, for the default team name


# ---------------------------------------------------------------------------
# Team names in the manifest (inter-squad matches: both sides are the same school)
# ---------------------------------------------------------------------------
def test_the_manifest_teams_are_the_team_names_not_the_schools():
  _admin()
  result = anvil.server.call("bi2_save_manifest", _form(match_name="t-intersquad", team_a="STET", team_b="STET"))
  assert result["ok"], result["errors"]
  row = app_tables.bi2_files.get(match_name="t-intersquad")
  assert row["manifest"]["teams"] == {"A": "Ann/Amy", "B": "Bea/Bo"}
  assert row["team_a"] == "STET" and row["team_b"] == "STET"      # the schools are kept as they are


def test_team_names_default_to_the_pairs_first_names_in_slot_order():
  _admin()
  for blank in ("", "   ", None):
    result = anvil.server.call("bi2_save_manifest", _form(match_name="t-default", team_a_name=blank, team_b_name=blank))
    assert result["ok"], result["errors"]
    assert app_tables.bi2_files.get(match_name="t-default")["manifest"]["teams"] == {"A": "Ann/Amy", "B": "Bea/Bo"}


def test_a_typed_team_name_is_used_instead_of_the_default():
  _admin()
  anvil.server.call("bi2_save_manifest", _form(match_name="t-typed", team_a_name="Blue Pair"))
  assert app_tables.bi2_files.get(match_name="t-typed")["manifest"]["teams"] == {"A": "Blue Pair", "B": "Bea/Bo"}


def test_two_teams_with_the_same_name_are_refused():
  _admin()
  for a, b in [("Same", "Same"), ("Same", " same "), ("Ann/Amy", "ann/amy")]:
    result = anvil.server.call("bi2_save_manifest", _form(match_name="t-same", team_a_name=a, team_b_name=b))
    assert not result["ok"] and any("must be different" in e for e in result["errors"]), (a, b)
    assert app_tables.bi2_files.get(match_name="t-same") is None


def test_default_names_that_come_out_the_same_are_refused():
  _admin()
  players = _form()["players"]
  players["B1"] = dict(players["B1"], shortname="Ann")             # both pairs would be "Ann/Amy"
  players["B2"] = dict(players["B2"], shortname="Amy")
  result = anvil.server.call("bi2_save_manifest", _form(match_name="t-same2", players=players,
                                                        team_a_name="", team_b_name=""))
  assert not result["ok"] and any("must be different" in e for e in result["errors"])
  assert app_tables.bi2_files.get(match_name="t-same2") is None


def test_a_missing_team_name_with_no_first_names_is_refused():
  _admin()
  players = {slot: {k: v for k, v in p.items() if k != "shortname"} for slot, p in _form()["players"].items()}
  result = anvil.server.call("bi2_save_manifest", _form(match_name="t-noname", players=players,
                                                        team_a_name="", team_b_name="Bea/Bo"))
  assert not result["ok"] and any("team A name" in e for e in result["errors"])
  assert app_tables.bi2_files.get(match_name="t-noname") is None
