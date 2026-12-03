from ._anvil_designer import bi2_adminTemplate
from anvil import *
import anvil.server
from ..bi2_manifest import bi2_manifest
from ..bi2_import import bi2_import
from ..bi2_convert import bi2_convert


class bi2_admin(bi2_adminTemplate):
  def __init__(self, **properties):
    super().__init__(**properties)
    # Ask the server if we are allowed here. The server does the real check
    # (logged in + team INTERNALS). If not allowed, it raises PermissionDenied.
    email = anvil.server.call('bi2_check_access')
    self.intro_label.text = "Signed in as " + email + " (team INTERNALS). BI 2.0 tools will appear here."

  @handle("manifest_button", "click")
  def manifest_button_click(self, **event_args):
    """Show the New Match Manifest form below the buttons."""
    self.content_panel.clear()
    self.content_panel.add_component(bi2_manifest())

  @handle("import_button", "click")
  def import_button_click(self, **event_args):
    """Show the Import beach-cv Export form below the buttons."""
    self.content_panel.clear()
    self.content_panel.add_component(bi2_import())

  @handle("convert_button", "click")
  def convert_button_click(self, **event_args):
    """Show the Convert to PPR2 form below the buttons."""
    self.content_panel.clear()
    self.content_panel.add_component(bi2_convert())
