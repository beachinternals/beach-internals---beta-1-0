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
