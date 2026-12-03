from ._anvil_designer import bi2_manifestTemplate
from anvil import *
import anvil.server
import anvil.media


class bi2_manifest(bi2_manifestTemplate):
  """Admin form: make the match manifest JSON that beach-cv needs, and save it in bi2_files.
  All data-table work happens in server functions (bi2_admin_server.py)."""

  def __init__(self, **properties):
    super().__init__(**properties)
    self.saved_name = None          # the manifest name after a successful save
    self.auto_team_names = {"A": "", "B": ""}   # the last team name we filled in ourselves (so typed names are kept)
    # The four player slots: slot -> (player drop-down, jersey box)
    self.slots = {
      "A1": (self.a1_drop, self.a1_jersey), "A2": (self.a2_drop, self.a2_jersey),
      "B1": (self.b1_drop, self.b1_jersey), "B2": (self.b2_drop, self.b2_jersey),
    }
    self.lgy_drop.items = anvil.server.call('bi2_get_lgy_options')
    # Start on the user's default league | gender | year (users table), if there is one
    default_lgy = anvil.server.call('bi2_get_default_lgy')
    if default_lgy:
      self.lgy_drop.selected_value = default_lgy
      self.lgy_drop_change()      # setting the value in code doesn't fire the change event

  # ---- choosing league / team / players -----------------------------------
  @handle("lgy_drop", "change")
  def lgy_drop_change(self, **event_args):
    """A league|gender|year was chosen: load the comp levels, venues and teams, and clear the players."""
    teams = []
    lookups = {"comp_l1": [], "comp_l3": [], "venues": []}
    if self.lgy_drop.selected_value:
      league = self.lgy_drop.selected_value.split("|")[0]
      lookups = anvil.server.call('bi2_get_lookups', league)
      teams = anvil.server.call('bi2_get_teams', self.lgy_drop.selected_value)
    self.comp_l1_drop.items = lookups["comp_l1"]
    self.comp_l3_drop.items = lookups["comp_l3"]
    self.venue_drop.items = lookups["venues"]
    for drop in (self.comp_l1_drop, self.comp_l3_drop, self.venue_drop):
      drop.selected_value = None
    self.comp_l1_drop_change()
    self.team_a_drop.items = teams
    self.team_b_drop.items = teams
    self.team_a_drop.selected_value = None
    self.team_b_drop.selected_value = None
    self.team_a_drop_change()
    self.team_b_drop_change()

  @handle("comp_l1_drop", "change")
  def comp_l1_drop_change(self, **event_args):
    """comp_l2 choices depend on the league and the chosen comp_l1."""
    items = []
    if self.lgy_drop.selected_value and self.comp_l1_drop.selected_value:
      league = self.lgy_drop.selected_value.split("|")[0]
      items = anvil.server.call('bi2_get_comp_l2', league, self.comp_l1_drop.selected_value)
    self.comp_l2_drop.items = items
    self.comp_l2_drop.selected_value = None

  @handle("video_picker", "change")
  def video_picker_change(self, file_name=None, **event_args):
    """A video file was chosen: copy its name (only the name) into the video file name box."""
    self.video_box.text = file_name or ""

  def _load_players(self, team_drop, slots):
    """Fill the two player drop-downs for one team. Each item is (label, player dict)."""
    players = []
    if self.lgy_drop.selected_value and team_drop.selected_value:
      players = anvil.server.call('bi2_get_players', self.lgy_drop.selected_value,
                                  team_drop.selected_value)
    items = [(p["label"], p) for p in players]
    for slot in slots:
      drop, jersey = self.slots[slot]
      drop.items = items
      drop.selected_value = None
      jersey.text = ""
    self._update_team_name(slots[0][0])

  @handle("team_a_drop", "change")
  def team_a_drop_change(self, **event_args):
    self._load_players(self.team_a_drop, ["A1", "A2"])

  @handle("team_b_drop", "change")
  def team_b_drop_change(self, **event_args):
    self._load_players(self.team_b_drop, ["B1", "B2"])

  def _fill_jersey(self, slot):
    """When a player is picked, fill in the jersey number from the master list (can be edited)."""
    drop, jersey = self.slots[slot]
    player = drop.selected_value
    jersey.text = player["jersey"] if player and player["jersey"] is not None else ""

  def _update_team_name(self, team):
    """The team name starts as the pair's first names, e.g. "Monika/Lucie", once both players are picked.
    A name you typed yourself is never overwritten."""
    box = self.team_a_name_box if team == "A" else self.team_b_name_box
    first, second = self.slots[f"{team}1"][0].selected_value, self.slots[f"{team}2"][0].selected_value
    default = f"{first['shortname']}/{second['shortname']}" if first and second and first["shortname"] and second["shortname"] else ""
    if (box.text or "") in ("", self.auto_team_names[team]):
      box.text = default
      self.auto_team_names[team] = default

  @handle("a1_drop", "change")
  def a1_drop_change(self, **event_args):
    self._fill_jersey("A1")
    self._update_team_name("A")

  @handle("a2_drop", "change")
  def a2_drop_change(self, **event_args):
    self._fill_jersey("A2")
    self._update_team_name("A")

  @handle("b1_drop", "change")
  def b1_drop_change(self, **event_args):
    self._fill_jersey("B1")
    self._update_team_name("B")

  @handle("b2_drop", "change")
  def b2_drop_change(self, **event_args):
    self._fill_jersey("B2")
    self._update_team_name("B")

  # ---- saving ---------------------------------------------------------------
  def _player_answer(self, slot):
    """One slot's answer: player_id, name and jersey (text). Missing values are None."""
    drop, jersey = self.slots[slot]
    player = drop.selected_value
    text = str(jersey.text if jersey.text is not None else "").strip()     # always text, never a number
    return {
      "player_id": player["player_id"] if player else None,
      "name": player["name"] if player else None,
      "shortname": player["shortname"] if player else None,
      "jersey": text if text else None,        # sent as text; the server checks it
    }

  @handle("save_button", "click")
  def save_button_click(self, **event_args):
    """Send the answers to the server; it builds, checks and saves the manifest."""
    if not self.lgy_drop.selected_value:
      Notification("Please choose League | Gender | Year first.").show()
      return
    form = {
      "lgy": self.lgy_drop.selected_value,
      "comp_l1": self.comp_l1_drop.selected_value, "comp_l2": self.comp_l2_drop.selected_value,
      "comp_l3": self.comp_l3_drop.selected_value,
      "date": self.date_picker.date, "start_time": self.start_time_box.text,
      "venue": self.venue_drop.selected_value,
      "team_a": self.team_a_drop.selected_value, "team_b": self.team_b_drop.selected_value,   # the schools
      "team_a_name": self.team_a_name_box.text, "team_b_name": self.team_b_name_box.text,     # the names in the manifest
      "players": {slot: self._player_answer(slot) for slot in self.slots},
      "scores_text": self.scores_box.text,
      "video_continuity": self.continuity_drop.selected_value,
      "video_filename": self.video_box.text,
      "match_name": self.match_name_box.text,
    }
    self.save_button.enabled = False
    try:
      result = anvil.server.call('bi2_save_manifest', form)
    finally:
      self.save_button.enabled = True

    # Show what happened: errors first, then warnings
    lines = []
    if result["ok"]:
      self.saved_name = result["match_name"]
      verb = "replaced" if result["replaced"] else "saved"
      lines.append(f"Manifest '{result['match_name']}' {verb}.")
    else:
      self.saved_name = None
      lines.append("NOT saved. Please fix:")
    lines += ["  ERROR: " + e for e in result["errors"]]
    lines += ["  warning: " + w for w in result["warnings"]]
    self.result_box.text = "\n".join(lines)
    self.result_box.visible = True
    self.download_button.visible = result["ok"]

  @handle("download_button", "click")
  def download_button_click(self, **event_args):
    """Download the saved manifest as a .json file for beach-cv."""
    if self.saved_name:
      anvil.media.download(anvil.server.call('bi2_get_manifest_file', self.saved_name))
