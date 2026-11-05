"""Member 5 Tkinter GUI following the requested Users | Messages | Composer sketch.

All widget operations happen on the Tk main thread. Workers post events to
ClientCore, polled by root.after(), including file-transfer progress callbacks.
"""
from __future__ import annotations

import datetime as dt
import os
from pathlib import Path
import threading
import tkinter as tk
from tkinter import filedialog, messagebox, scrolledtext, simpledialog, ttk

from client.client_core import ClientCore

BG = "#F3F6FA"
WHITE = "#FFFFFF"
INK = "#17273E"
MUTED = "#6C7F96"
BLUE = "#2563EB"
BLUE_PALE = "#EFF5FF"
BORDER = "#DEE6F0"
GREEN = "#15985E"


class CollaborationApp:
    def __init__(self, core: ClientCore, prefill_username: str = "", root=None):
        self.core = core
        self.root = root if root is not None else tk.Tk()
        self.root.title("ST-Proto  |  Distributed Collaboration")
        self.root.geometry("1160x740")
        self.root.minsize(830, 550)
        self.root.configure(bg=BG)
        self.root.protocol("WM_DELETE_WINDOW", self._close)
        self.prefill_username = prefill_username
        self._stopping = False
        self._login_window = None
        self._login_button = None
        self._chat_views: dict[str, scrolledtext.ScrolledText] = {}
        self._tab_frames: dict[str, ttk.Frame] = {}
        self._tab_to_peer: dict[str, str] = {}
        self._last_transfer_id = None
        self._pending_login = False
        self._current_usernames: list[str] = []
        self._build_style()
        self._build_layout()
        self.root.after(100, self._poll)
        self.root.after(250, self._show_login)

    def _build_style(self):
        style = ttk.Style(self.root)
        if "clam" in style.theme_names():
            style.theme_use("clam")
        style.configure("App.TFrame", background=BG)
        style.configure("White.TFrame", background=WHITE)
        style.configure("TNotebook", background=WHITE, borderwidth=0)
        style.configure("TNotebook.Tab", background=BG, foreground=INK,
                        padding=(16, 10), font=("Segoe UI", 10))
        style.map("TNotebook.Tab", background=[("selected", WHITE)],
                  foreground=[("selected", BLUE)])
        style.configure("Blue.Horizontal.TProgressbar", troughcolor=BORDER,
                        background=BLUE, borderwidth=0)

    def _build_layout(self):
        # App header
        bar = tk.Frame(self.root, bg=WHITE, height=72, highlightbackground=BORDER,
                       highlightthickness=1)
        bar.pack(fill="x")
        bar.pack_propagate(False)
        tk.Label(bar, text="ST", bg=BLUE, fg="white", font=("Segoe UI", 15, "bold"),
                 padx=11, pady=7).pack(side="left", padx=(20, 12), pady=12)
        header_text = tk.Frame(bar, bg=WHITE)
        header_text.pack(side="left", pady=11)
        tk.Label(header_text, text="Collaboration Workspace", bg=WHITE, fg=INK,
                 font=("Segoe UI", 14, "bold")).pack(anchor="w")
        tk.Label(header_text, text="Secure chat  /  Reliable file sharing", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 9)).pack(anchor="w")
        self.login_action = tk.Button(bar, text="Connect", command=self._show_login,
                                      fg=BLUE, bg=WHITE, activebackground=BLUE_PALE,
                                      relief="flat", cursor="hand2", font=("Segoe UI", 10, "bold"))
        self.login_action.pack(side="right", padx=(8, 22), pady=18)
        self.status_dot = tk.Label(bar, text="●", bg=WHITE, fg="#E79A32", font=("Segoe UI", 12))
        self.status_dot.pack(side="right", padx=(4, 4))
        self.status_label = tk.Label(bar, text="Not connected", bg=WHITE, fg=MUTED,
                                     font=("Segoe UI", 10))
        self.status_label.pack(side="right")

        # Left side: users list, exactly as requested by user's wireframe.
        main = tk.Frame(self.root, bg=BG)
        main.pack(fill="both", expand=True, padx=16, pady=16)
        side = tk.Frame(main, bg=WHITE, width=270, highlightbackground=BORDER,
                        highlightthickness=1)
        side.pack(side="left", fill="y", padx=(0, 13))
        side.pack_propagate(False)
        tk.Label(side, text="USERS LIST", bg=WHITE, fg=MUTED,
                 font=("Segoe UI", 10, "bold")).pack(anchor="w", padx=18, pady=(23, 6))
        self.users_count = tk.Label(side, text="0 online", bg=WHITE, fg=INK,
                                    font=("Segoe UI", 18, "bold"))
        self.users_count.pack(anchor="w", padx=18, pady=(0, 16))
        tk.Frame(side, bg=BORDER, height=1).pack(fill="x", padx=16, pady=(0, 12))
        self.global_button = tk.Button(side, text="  #   Global Chat", anchor="w",
                                       bg=BLUE_PALE, fg=BLUE, bd=0, relief="flat",
                                       font=("Segoe UI", 11, "bold"), cursor="hand2",
                                       command=lambda: self.notebook.select(self._tab_frames["__global__"]))
        self.global_button.pack(fill="x", padx=12, pady=(0, 16), ipady=10)
        tk.Label(side, text="ONLINE PEOPLE  ·  double-click to DM", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 9, "bold")).pack(anchor="w", padx=18, pady=(4, 8))
        listframe = tk.Frame(side, bg=WHITE)
        listframe.pack(fill="both", expand=True, padx=14)
        self.roster = tk.Listbox(listframe, relief="flat", highlightthickness=0,
                                 selectbackground=BLUE_PALE, selectforeground=BLUE,
                                 bg=WHITE, fg=INK, font=("Segoe UI", 11),
                                 activestyle="none", bd=0)
        scroll = ttk.Scrollbar(listframe, orient="vertical", command=self.roster.yview)
        self.roster.configure(yscrollcommand=scroll.set)
        self.roster.pack(side="left", fill="both", expand=True)
        scroll.pack(side="right", fill="y")
        self.roster.bind("<Double-Button-1>", self._roster_open)
        self.roster.bind("<Return>", self._roster_open)
        tk.Label(side, text="Tip: choose someone to send a file", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 9), wraplength=230,
                 justify="left").pack(anchor="w", padx=18, pady=(6, 17))

        # Right side: messages list (top), new message box (bottom).
        right = tk.Frame(main, bg=WHITE, highlightthickness=1,
                         highlightbackground=BORDER)
        right.pack(side="left", fill="both", expand=True)
        panehead = tk.Frame(right, bg=WHITE, height=66)
        panehead.pack(fill="x", padx=20)
        panehead.pack_propagate(False)
        tk.Label(panehead, text="MESSAGES LIST", bg=WHITE, fg=INK,
                 font=("Segoe UI", 13, "bold")).pack(side="left", pady=18)
        tk.Label(panehead, text="Global & private conversations", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 9)).pack(side="right", pady=20)
        tk.Frame(right, bg=BORDER, height=1).pack(fill="x")
        self.notebook = ttk.Notebook(right)
        self.notebook.pack(fill="both", expand=True, padx=12, pady=(6, 0))
        self.notebook.bind("<<NotebookTabChanged>>", self._on_tab_changed)
        self._create_chat_tab("__global__", "# Global Chat")

        tk.Frame(right, bg=BORDER, height=1).pack(fill="x", padx=14, pady=(4, 0))
        composer = tk.Frame(right, bg=WHITE)
        composer.pack(fill="x", padx=18, pady=(14, 16))
        top = tk.Frame(composer, bg=WHITE)
        top.pack(fill="x", pady=(0, 8))
        tk.Label(top, text="NEW MESSAGE BOX", bg=WHITE, fg=INK,
                 font=("Segoe UI", 10, "bold")).pack(side="left")
        self.to_label = tk.Label(top, text="To: Everyone", bg=WHITE, fg=MUTED,
                                 font=("Segoe UI", 10))
        self.to_label.pack(side="right")
        self.compose = tk.Text(composer, height=3, relief="flat", bd=0,
                               highlightthickness=1, highlightbackground=BORDER,
                               highlightcolor=BLUE, wrap="word", font=("Segoe UI", 11),
                               bg="#FAFCFF", fg=INK, padx=11, pady=10)
        self.compose.pack(fill="x", pady=(0, 11))
        self.compose.bind("<Return>", self._enter_send)
        actions = tk.Frame(composer, bg=WHITE)
        actions.pack(fill="x")
        self.send_file_button = tk.Button(
            actions, text="  Send File", command=self._send_file, bg=BLUE_PALE,
            fg=BLUE, activebackground="#DDEBFF", bd=0,
            font=("Segoe UI", 10, "bold"), cursor="hand2", padx=14, pady=9)
        self.send_file_button.pack(side="left")
        self.send_button = tk.Button(
            actions, text="Send Message  ➤", command=self._send_message, bg=BLUE,
            fg="white", activebackground="#1545AD", activeforeground="white",
            bd=0, font=("Segoe UI", 10, "bold"), cursor="hand2", padx=15, pady=9)
        self.send_button.pack(side="right")
        tk.Label(actions, text="Enter: send  ·  Shift+Enter: newline", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 9)).pack(side="right", padx=14)
        progline = tk.Frame(composer, bg=WHITE)
        progline.pack(fill="x", pady=(12, 0))
        self.progress = ttk.Progressbar(progline, orient="horizontal", mode="determinate",
                                         maximum=100, style="Blue.Horizontal.TProgressbar")
        self.progress.pack(fill="x", expand=True, side="left", padx=(0, 12))
        self.progress_label = tk.Label(progline, text="No active file transfer", bg=WHITE,
                                       fg=MUTED, font=("Segoe UI", 9), width=33, anchor="w")
        self.progress_label.pack(side="left")
        self.cancel_button = tk.Button(progline, text="Cancel", command=self._cancel_file,
                                       bg=WHITE, fg="#C2484B", bd=0, cursor="hand2",
                                       font=("Segoe UI", 9))
        self.cancel_button.pack(side="right")
        self.cancel_button.configure(state="disabled")

    def _create_chat_tab(self, key, title):
        if key in self._chat_views:
            return self._tab_frames[key]
        frame = ttk.Frame(self.notebook, style="White.TFrame")
        chat = scrolledtext.ScrolledText(frame, state="disabled", wrap="word", bg=WHITE,
                                         fg=INK, font=("Segoe UI", 11), bd=0,
                                         relief="flat", padx=16, pady=15,
                                         insertbackground=BLUE, height=8)
        chat.pack(fill="both", expand=True)
        chat.tag_config("who", foreground=BLUE, font=("Segoe UI", 10, "bold"), spacing1=12)
        chat.tag_config("me", foreground=GREEN, font=("Segoe UI", 10, "bold"), spacing1=12)
        chat.tag_config("msg", foreground=INK, font=("Segoe UI", 11), spacing3=10, lmargin1=6, lmargin2=6)
        chat.tag_config("system", foreground=MUTED, font=("Segoe UI", 10, "italic"), spacing1=12)
        self.notebook.add(frame, text=title)
        self._chat_views[key] = chat
        self._tab_frames[key] = frame
        self._tab_to_peer[str(frame)] = key
        return frame

    def _append(self, key: str, who: str, text: str, *, own=False, system=False):
        if key not in self._chat_views:
            self._create_chat_tab(key, f"@ {key}")
        view = self._chat_views[key]
        view.configure(state="normal")
        stamp = dt.datetime.now().strftime("%H:%M")
        if system:
            view.insert("end", f"{text}\n", "system")
        else:
            view.insert("end", f"{who}  ·  {stamp}\n", "me" if own else "who")
            view.insert("end", text + "\n", "msg")
        view.configure(state="disabled")
        view.see("end")

    def _roster_open(self, _event=None):
        selection = self.roster.curselection()
        if selection:
            peer = self._current_usernames[selection[0]]
            self.notebook.select(self._create_chat_tab(peer, f"@ {peer}"))
            self.compose.focus_set()

    def _current_peer(self):
        tab = self.notebook.select()
        return self._tab_to_peer.get(tab, "__global__")

    def _on_tab_changed(self, _event=None):
        peer = self._current_peer()
        if hasattr(self, "to_label"):
            self.to_label.config(text="To: Everyone" if peer == "__global__" else f"To: {peer}")

    def _enter_send(self, event):
        if event.state & 0x0001:  # Shift-Return = newline
            return None
        self._send_message()
        return "break"

    def _send_message(self):
        text = self.compose.get("1.0", "end-1c").strip()
        if not text:
            return
        peer = self._current_peer()
        try:
            self.core.send_chat(text, None if peer == "__global__" else peer)
        except Exception as exc:
            messagebox.showerror("Message not sent", str(exc), parent=self.root)
            return
        self.compose.delete("1.0", "end")

    def _send_file(self):
        if not self.core.is_connected:
            messagebox.showwarning("Not connected", "Connect to the server first.", parent=self.root)
            return
        peer = self._current_peer()
        if peer == "__global__":
            selection = self.roster.curselection()
            if selection:
                peer = self._current_usernames[selection[0]]
            else:
                messagebox.showinfo("Choose a recipient",
                                    "Double-click an online user to start a private conversation,\n"
                                    "then select Send File. Files are transferred to one person.",
                                    parent=self.root)
                return
        filename = filedialog.askopenfilename(title=f"Send file to {peer}", parent=self.root)
        if not filename:
            return
        try:
            handle = self.core.send_file(filename, peer)
            # Even when the recipient was selected from Global Chat, show the
            # transfer in that person's DM, not in the global conversation.
            self.notebook.select(self._create_chat_tab(peer, f"@ {peer}"))
            self._last_transfer_id = handle.transfer_id
            self.progress["value"] = 0
            self.progress_label.config(text=f"Sending {Path(filename).name}: 0%")
            self.cancel_button.config(state="normal")
        except Exception as exc:
            messagebox.showerror("Unable to send file", str(exc), parent=self.root)

    def _cancel_file(self):
        if self._last_transfer_id is not None:
            self.core.cancel_transfer(self._last_transfer_id)
            self.cancel_button.configure(state="disabled")
            self.progress_label.config(text="Cancelling file transfer...")

    def _poll(self):
        if self._stopping:
            return
        for event in self.core.drain_events(200):
            kind = event["type"]
            if kind == "roster":
                self._update_roster(event["users"])
            elif kind == "chat":
                own = bool(event.get("outgoing"))
                peer = ((event.get("recipient") if own else event["sender"])
                        if event.get("private") else "__global__")
                self._append(peer, "You" if own else event["sender"], event["text"], own=own)
            elif kind == "status":
                connected = event.get("connected", False)
                self.status_dot.config(fg=GREEN if connected else "#D18A31")
                self.status_label.config(text=event.get("text", "Connected" if connected else "Disconnected"))
                self.login_action.config(text="Disconnect" if connected else "Connect",
                                         command=self._logout if connected else self._show_login)
                if connected and self._login_window is not None:
                    self._login_window.destroy()
                    self._login_window = None
                    self._pending_login = False
                    self.compose.focus_set()
            elif kind == "error":
                self._append("__global__", "", "Error: " + event["text"], system=True)
                if self._login_window is not None and self._pending_login:
                    self._pending_login = False
                    if self._login_button is not None:
                        self._login_button.config(state="normal", text="Connect")
                    messagebox.showerror("Unable to connect", event["text"], parent=self._login_window)
            elif kind == "file_started":
                self._append(event["recipient"], "", f"Sending {event['filename']}...", system=True)
            elif kind == "file_sent":
                self._append(event["recipient"], "", f"File sent: {event['filename']}", system=True)
                self.cancel_button.config(state="disabled")
            elif kind == "file_received":
                # The relay authenticates the sender on FILE_OFFER; the file
                # engine propagates that identity with the transfer result.
                sender = event.get("sender")
                if sender:
                    self._append(sender, "", f"File received from {sender}: {event['filename']} → {event['path']}", system=True)
                else:
                    # Never misroute a private transfer notice into Global Chat.
                    # Legacy/invalid events lacking identity cannot be placed
                    # in a trustworthy private conversation.
                    messagebox.showwarning(
                        "Unknown file sender",
                        f"Received {event['filename']}, but sender metadata is missing.\n"
                        f"Saved to: {event['path']}", parent=self.root)
            elif kind == "transfer":
                # Show the latest sender transfer, otherwise incoming progress.
                if event["direction"] == "send":
                    if event["transfer_id"] != self._last_transfer_id:
                        continue
                elif self._last_transfer_id is not None and self.cancel_button["state"] != "disabled":
                    continue
                pct = min(100, max(0, round(100 * event["fraction"])))
                self.progress["value"] = pct
                self.progress_label.config(text=f"{event['filename']} · {event['status']} {pct}%")
                if event["status"] == "completed":
                    self.cancel_button.config(state="disabled")
        self.root.after(100, self._poll)

    def _update_roster(self, users):
        selected = {self._current_usernames[i] for i in self.roster.curselection()
                    if i < len(self._current_usernames)}
        own = self.core.username
        others = [u for u in users if u != own]
        self._current_usernames = others
        self.roster.delete(0, "end")
        for index, user in enumerate(others):
            self.roster.insert("end", "●  " + user)
            if user in selected:
                self.roster.selection_set(index)
        self.users_count.config(text=f"{len(others)} online")

    def _show_login(self):
        if self._stopping or self.core.is_connected or self._login_window is not None:
            return
        win = tk.Toplevel(self.root)
        self._login_window = win
        win.title("Connect to Collaboration Server")
        win.configure(bg=WHITE)
        win.geometry("440x555")
        win.resizable(False, False)
        win.transient(self.root)
        win.grab_set()
        win.protocol("WM_DELETE_WINDOW", lambda: self._close_login())
        panel = tk.Frame(win, bg=WHITE, padx=28, pady=20)
        panel.pack(fill="both", expand=True)
        tk.Label(panel, text="Join workspace", bg=WHITE, fg=INK,
                 font=("Segoe UI", 19, "bold")).pack(anchor="w", pady=(0, 4))
        tk.Label(panel, text="Enter your session and server details.", bg=WHITE,
                 fg=MUTED, font=("Segoe UI", 10)).pack(anchor="w", pady=(0, 14))
        fields = [
            ("Username", self.prefill_username, False),
            ("Server IP / hostname", self.core.server_host, False),
            ("TCP control port", str(self.core.tcp_port), False),
            ("UDP streaming port", str(self.core.udp_port), False),
            ("Room password (optional)", self.core.room_password, True),
        ]
        entries = []
        for label, default, secret in fields:
            tk.Label(panel, text=label, bg=WHITE, fg=INK,
                     font=("Segoe UI", 9, "bold")).pack(anchor="w", pady=(7, 3))
            ent = tk.Entry(panel, bg="#F8FAFD", fg=INK, relief="solid", bd=1,
                           highlightthickness=0, font=("Segoe UI", 10),
                           show="●" if secret else "")
            ent.pack(fill="x", ipady=5)
            ent.insert(0, default)
            entries.append(ent)
        tk.Label(panel, text="Password must match the server. Blank = no encryption.",
                 bg=WHITE, fg=MUTED, font=("Segoe UI", 8)).pack(anchor="w", pady=(5, 8))

        def connect():
            if self._pending_login:
                return
            try:
                self.core.configure(server_host=entries[1].get(), tcp_port=int(entries[2].get()),
                                    udp_port=int(entries[3].get()), room_password=entries[4].get())
                name = entries[0].get().strip()
                if not name:
                    raise ValueError("Username is required")
                self.prefill_username = name
            except ValueError as exc:
                messagebox.showerror("Invalid configuration", str(exc), parent=win)
                return
            self._pending_login = True
            self._login_button.config(state="disabled", text="Connecting...")
            threading.Thread(target=self._do_login, args=(name,), daemon=True).start()

        self._login_button = tk.Button(panel, text="Connect", command=connect,
                                       bg=BLUE, fg="white", activebackground="#1545AD",
                                       activeforeground="white", relief="flat",
                                       font=("Segoe UI", 11, "bold"), pady=9)
        self._login_button.pack(fill="x", pady=(4, 0))
        entries[0].focus_set()
        for entry in entries:
            entry.bind("<Return>", lambda _event: connect())

    def _do_login(self, username):
        try:
            self.core.login(username)
        except Exception:
            pass  # ClientCore has already enqueued a descriptive error event.

    def _close_login(self):
        if self._pending_login:
            return
        if self._login_window is not None:
            self._login_window.destroy()
            self._login_window = None

    def _logout(self):
        threading.Thread(target=self.core.disconnect, daemon=True).start()

    def _close(self):
        self._stopping = True
        if self._login_window is not None:
            try:
                self._login_window.grab_release()
            except tk.TclError:
                pass
        self.root.destroy()
        threading.Thread(target=self.core.disconnect, daemon=True).start()

    def run(self):
        self.root.mainloop()
