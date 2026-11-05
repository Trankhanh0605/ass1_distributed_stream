"""Regressions for private file notification routing (no Tk display needed)."""
from __future__ import annotations

import unittest
from types import SimpleNamespace
from unittest.mock import Mock, MagicMock, patch

from gui.app_gui import CollaborationApp


class PrivateFileChatRoutingTests(unittest.TestCase):
    def make_app(self, events):
        # Bypass the Tk window, but execute the actual GUI polling/routing code.
        app = object.__new__(CollaborationApp)
        app._stopping = False
        app.core = SimpleNamespace(drain_events=lambda count: list(events))
        app.root = Mock()
        app._append = Mock()
        return app

    def test_received_file_is_shown_in_sender_dm_not_global(self):
        app = self.make_app([{'type': 'file_received', 'sender': 'Trung',
                              'filename': 'report.pdf', 'path': 'downloads/report.pdf'}])
        app._poll()
        app._append.assert_called_once()
        args, kwargs = app._append.call_args
        self.assertEqual(args[0], 'Trung')
        self.assertIn('report.pdf', args[2])
        self.assertTrue(kwargs['system'])
        app.root.after.assert_called_once_with(100, app._poll)

    def test_multiple_senders_route_to_separate_private_tabs(self):
        app = self.make_app([
            {'type': 'file_received', 'sender': 'Trung',
             'filename': 'a.pdf', 'path': 'downloads/a.pdf'},
            {'type': 'file_received', 'sender': 'Binh',
             'filename': 'b.pdf', 'path': 'downloads/b.pdf'},
        ])
        app._poll()
        self.assertEqual([c.args[0] for c in app._append.call_args_list],
                         ['Trung', 'Binh'])

    def test_sender_switches_from_global_to_recipient_dm(self):
        app = object.__new__(CollaborationApp)
        app.core = Mock(is_connected=True)
        app.core.send_file.return_value = SimpleNamespace(transfer_id=42)
        app._current_peer = lambda: '__global__'
        app.roster = Mock()
        app.roster.curselection.return_value = (0,)
        app._current_usernames = ['Khanh']
        app.root = Mock()
        app.notebook = Mock()
        app._create_chat_tab = Mock(return_value='dm-tab')
        app.progress = MagicMock()
        app.progress_label = Mock()
        app.cancel_button = Mock()
        with patch('gui.app_gui.filedialog.askopenfilename', return_value='/tmp/report.pdf'):
            CollaborationApp._send_file(app)
        app.core.send_file.assert_called_once_with('/tmp/report.pdf', 'Khanh')
        app._create_chat_tab.assert_called_once_with('Khanh', '@ Khanh')
        app.notebook.select.assert_called_once_with('dm-tab')
        self.assertEqual(app._last_transfer_id, 42)

    def test_missing_sender_is_not_misrouted_to_global(self):
        app = self.make_app([{'type': 'file_received', 'filename': 'unknown.pdf',
                              'path': 'downloads/unknown.pdf'}])
        with patch('gui.app_gui.messagebox.showwarning') as warning:
            app._poll()
        app._append.assert_not_called()
        warning.assert_called_once()


if __name__ == '__main__':
    unittest.main()
