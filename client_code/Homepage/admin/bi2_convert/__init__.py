from ._anvil_designer import bi2_convertTemplate
from anvil import *
import anvil.server
import anvil.media


class bi2_convert(bi2_convertTemplate):
  """Admin form: convert one match's beach-cv export into the PPR2 table (see bi2_ppr_conversion.py).
  All the work happens in server functions."""

  def __init__(self, **properties):
    super().__init__(**properties)
    self.load_matches()

  def load_matches(self):
    """Fill the drop-down with the matches that have an export. Each item is (label, match name)."""
    items = []
    for m in anvil.server.call('bi2_list_convertible_matches'):
      done = f"converted {m['ppr2_date'].strftime('%Y-%m-%d %H:%M')}" if m['ppr2_date'] else "not converted yet"
      items.append((f"{m['match_name']}  ({done})", m['match_name']))
    self.match_drop.items = items

  @handle("match_drop", "change")
  def match_drop_change(self, **event_args):
    """A different match was chosen: hide the old result."""
    self.result_box.visible = False
    self.download_button.visible = False

  @handle("convert_button", "click")
  def convert_button_click(self, **event_args):
    """Run the conversion on the server and show what happened."""
    name = self.match_drop.selected_value
    if not name:
      Notification("Please choose a match first.").show()
      return
    self.convert_button.enabled = False
    try:
      result = anvil.server.call('bi2_convert_to_ppr2', name)
    finally:
      self.convert_button.enabled = True

    if result["ok"]:
      lines = [f"Converted '{name}': {result['n_points']} points saved."]
      lines += ["  issue: " + i for i in result["issues"]] or ["  no issues."]
      lines += ["  pause: " + p for p in result["pauses"]] or ["  no pauses found."]
    else:
      lines = ["NOT converted. Please fix:"] + ["  ERROR: " + e for e in result["errors"]]
    self.result_box.text = "\n".join(lines)
    self.result_box.visible = True
    self.download_button.visible = result["ok"]
    if result["ok"]:
      self.load_matches()
      self.match_drop.selected_value = name

  @handle("download_button", "click")
  def download_button_click(self, **event_args):
    """Download the converted table as a CSV file."""
    name = self.match_drop.selected_value
    if name:
      anvil.media.download(anvil.server.call('bi2_get_ppr2_file', name))
