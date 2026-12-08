=========
Changelog
=========

version 1.3.3.post5 (fork: Adi1231234/pylibmeshctrl)
====================================================

Improvements:
	* Shell.read and Shell.expect wait for data to arrive instead of spinning on sleep(0), and the
	  new Shell.read_some(timeout) returns what has arrived, waiting for some when nothing has, so a
	  caller no longer polls read(block=False) on a timer

Bugs:
	* A session with auto_reconnect that had connected survives a reconnect whose handshake times
	  out: it is retried like any other network failure, where it used to end the session for good

version 1.3.3.post4 (fork: Adi1231234/pylibmeshctrl)
====================================================

Improvements:
	* cryptography has a floor (>=46.0.5) instead of a 46.0.x cap, so it installs beside aioquic

version 1.3.3.post3 (fork: Adi1231234/pylibmeshctrl)
====================================================

Improvements:
	* Session.ls lists a folder on a device through the cached files tunnel, like upload and
	  download, so a caller can see what is there before sending without opening another tunnel

version 1.3.3.post2 (fork: Adi1231234/pylibmeshctrl)
====================================================

Improvements:
	* An upload sends its command, its first window of chunks and uploaddone at once instead of
	  waiting for uploadstart and for every ack: a small file takes one round trip, not three
	  (0.8 s -> 0.32 s through a relay with a 260 ms round trip)
	* upload takes append=True, which the agent already supports, to resume an upload that was cut
	  off; a failed upload's stats carry "stage": "open" (the device could not open the file, e.g.
	  its folder is missing) or "write"

Bugs:
	* Every upload chunk starts with the zero byte the agent strips, so a chunk that reaches the
	  agent after it failed to open the file can never be parsed as a command
	* A write error mid-upload fails the upload once the agent has answered every chunk in
	  flight, so no stray uploaderror fails the next upload on the tunnel
	* An upload error names the file and whether it could not be opened or written

version 1.3.3.post1 (fork: Adi1231234/pylibmeshctrl)
====================================================

Bugs:
	* Shell and file tunnels keep reading after MeshCentral's relay control message (a text frame
	  about 5 minutes into a tunnel), which used to end the listener and hang whatever was running
	* A file transfer fails with SocketError when its tunnel closes, instead of waiting forever, and
	  a tunnel closed cleanly by the far side reports alive=False
	* Tunnel defines auto_reconnect, so a closed tunnel records its real cause, not an AttributeError
	* An upload write error without a reqid fails the upload instead of stopping the listener
	* device_toast awaits its command (it raised every time) and sends the caller's title
	* An empty HTTP download (the agent never connected back) is a failure that falls back to the
	  websocket, not a successful 0-byte file

Improvements:
	* Downloads keep 64 blocks in flight instead of one per round trip (~45 KB/s -> line speed
	  through a relay with a 320 ms round trip)
	* Uploads send a chunk only as one is acked (16 in flight), so large uploads no longer starve
	  the websocket keepalive and drop at ~20 s

version 1.3.3
=============

Improvements:
	* Dependency bumps

Bugs:
	* Fix run_commands having an issue with ignore_output

version 1.3.2
=============

Improvements:
	* Fix race condition that could occur when running `run_command` or `run_console_command`

version 1.3.1
=============

Improvments:
	* Basically just everything in 1.3.0, this is a release fix

version 1.3.0
=============

Improvements:
	* Improved how run_commands was handled (#51)
	* Added remove device functionality (#52)
	* Added run_console_commands functionality (#55)

Bugs:
	* Silly documentation being wrong (#53)

version 1.2.2
=============

Improvements:
	* Added user agent to websocket headers

Bugs:
	* Fixed library's __version__ implementation
	* Fixed data from certain devices not showing up due to overloading websocket packet sizes

version 1.2.1
=============

Bugs:
	* Fixed handling of meshcentral's list_devices return with details=True

version 1.2.0
=============

Bugs:
	* Fixed agent sometimes being None causing an oxception
	* Fixed bad code in device_open_url

Features:
	* Changed websockets version to 15. This now uses the proxy implemention from that library, instead of the previous hack.
	* Added lastaddr and lastconnect to list_devices API

version 1.1.2
=============
Bugs:
	* Fixed semver for requirements. New version of websockets broke this library.

Security:
	* Updated cryptogaphy to ~44.0.1 to fix ssl vulnerability.

Version 1.1.1
=============
Bugs:
	* Fixed bug when running device_info when user has access to multiple meshes

Version 1.1.0
=============
Features:
	* Added overrides for meshcentral files for testing purposes
	* Added `users` field to `device` object

Bugs:
	* Fixed connection errors not raising immediately
	* Fixed run_commands parsing return from multiple devices incorrectly
	* Fixed listening to raw not removing its listener correctly
	* Fixed javascript timecodes not being handled in gnu environments
	* Changed some fstring formatting that locked the library into python >3.13


Version 1.0.0
=============

First release
