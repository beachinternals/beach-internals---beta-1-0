from ._anvil_designer import bi2_adminTemplate
from anvil import *
import anvil.server


class bi2_admin(bi2_adminTemplate):
  def __init__(self, **properties):
    super().__init__(**properties)
    # Ask the server if we are allowed here. The server does the real check
    # (logged in + team INTERNALS). If not allowed, it raises PermissionDenied.
    email = anvil.server.call('bi2_check_access')
    self.intro_label.text = "Signed in as " + email + " (team INTERNALS). BI 2.0 tools will appear here."
