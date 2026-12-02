from ._anvil_designer import bi2_importTemplate
from anvil import *
import anvil.server


class bi2_import(bi2_importTemplate):
  """Admin form: import the JSON export from beach-cv. The server checks it and stores it
  in bi2_files (bi2_admin_server.py). Nothing is saved here in the browser."""

  def __init__(self, **properties):
    super().__init__(**properties)

  @handle("file_loader", "change")
  def file_loader_change(self, file, **event_args):
    """A file was chosen: send it to the server to be checked and stored."""
    if file is None:
      return
    result = anvil.server.call('bi2_import_exchange', file)

    # The match already has an export: ask before replacing it
    if result["needs_confirm"]:
      if confirm(f"'{result['match_name']}' already has an export imported. Replace it with this file?",
                 title="Replace existing export?"):
        result = anvil.server.call('bi2_import_exchange', file, True)
      else:
        self.result_box.text = "Nothing changed. The existing export was kept."
        self.result_box.visible = True
        self.file_loader.clear()
        return

    # Show what happened: errors first, then warnings
    if result["ok"]:
      verb = "replaced" if result["replaced"] else "imported"
      lines = [f"Export for '{result['match_name']}' {verb}."]
    else:
      lines = ["NOT imported. Please fix:"]
    lines += ["  ERROR: " + e for e in result["errors"]]
    lines += ["  warning: " + w for w in result["warnings"]]
    self.result_box.text = "\n".join(lines)
    self.result_box.visible = True
    self.file_loader.clear()      # so the same file can be chosen again after a fix
