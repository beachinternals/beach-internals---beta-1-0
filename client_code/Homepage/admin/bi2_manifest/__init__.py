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
    # The four player slots: slot -> (player drop-down, jersey box)
    self.slots = {
      "A1": (self.a1_drop, self.a1_jersey), "A2": (self.a2_drop, self.a2_jersey),
      "B1": (self.b1_drop, self.b1_jersey), "B2": (self.b2_drop, self.b2_jersey),
    }
    self.lgy_drop.items = anvil.server.call('bi2_get_lgy_options')

  # ---- choosing league / team / players -----------------------------------
  @handle("lgy_drop", "change")
  def lgy_drop_change(self, **event_args):
    """A league|gender|year was chosen: load the teams, and clear the players."""
    teams = []
    if self.lgy_drop.selected_value:
      teams = anvil.server.call('bi2_get_teams', self.lgy_drop.selected_value)
    self.team_a_drop.items = teams
    self.team_b_drop.items = teams
    self.team_a_drop.selected_value = None
    self.team_b_drop.selected_value = None
    self.team_a_drop_change()
    self.team_b_drop_change()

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
    jersey.text = str(player["jersey"]) if player and player["jersey"] is not None else ""

  @handle("a1_drop", "change")
  def a1_drop_change(self, **event_args):
    self._fill_jersey("A1")

  @handle("a2_drop", "change")
  def a2_drop_change(self, **event_args):
    self._fill_jersey("A2")

  @handle("b1_drop", "change")
  def b1_drop_change(self, **event_args):
    self._fill_jersey("B1")

  @handle("b2_drop", "change")
  def b2_drop_change(self, **event_args):
    self._fill_jersey("B2")

  # ---- saving ---------------------------------------------------------------
  def _player_answer(self, slot):
    """One slot's answer: player_id, name and jersey. Missing values are None."""
    drop, jersey = self.slots[slot]
    player = drop.selected_value
    text = (jersey.text or "").strip()
    return {
      "player_id": player["player_id"] if player else None,
      "name": player["name"] if player else None,
      "jersey": int(text) if text.isdigit() else None,
    }

  @handle("save_button", "click")
  def save_button_click(self, **event_args):
    """Send the answers to the server; it builds, checks and saves the manifest."""
    if not self.lgy_drop.selected_value:
      Notification("Please choose League | Gender | Year first.").show()
      return
    form = {
      "lgy": self.lgy_drop.selected_value,
      "comp_l1": self.comp_l1_box.text, "comp_l2": self.comp_l2_box.text,
      "comp_l3": self.comp_l3_box.text,
      "date": self.date_picker.date, "start_time": self.start_time_box.text,
      "venue": self.venue_box.text,
      "team_a": self.team_a_drop.selected_value, "team_b": self.team_b_drop.selected_value,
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
