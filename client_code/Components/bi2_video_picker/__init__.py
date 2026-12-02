from ._anvil_designer import bi2_video_pickerTemplate
from anvil import *


class bi2_video_picker(bi2_video_pickerTemplate):
  """A "choose file" button that only reads the file's NAME. The video is never uploaded or
  even read, so a large video costs nothing. Use it to avoid typing mistakes in file names.
  The browser gives only the name (not the folder), which is all we need.

  Property:  file_name  - the chosen file's name, or None
  Event:     change     - raised when a file is chosen, with file_name=..."""

  def __init__(self, **properties):
    self._file_name = None
    super().__init__(**properties)

  @property
  def file_name(self):
    return self._file_name

  @file_name.setter
  def file_name(self, value):
    self._file_name = value

  def input_change(self, event):
    """The browser's file chooser changed (a plain HTML event, so it gets the browser event)."""
    chosen = event.target.files.item(0)        # the first chosen file, or None if cleared
    self._file_name = chosen.name if chosen is not None else None
    self.raise_event("change", file_name=self._file_name)
