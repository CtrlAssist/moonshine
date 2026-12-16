# Tips & Tricks

Recipes for common problems, one for each section.
See the [Configuration](README.md#configuration) section of the README for the configuration fields.

## Table of Contents

- **Steam and launchers**
  - [Close a desktop Steam before streaming Steam](#close-a-desktop-steam-before-streaming-steam)
  - [Close a desktop Lutris before streaming a Lutris game](#close-a-desktop-lutris-before-streaming-a-lutris-game)
  - [Run Flatpak Steam inside Moonshine's compositor](#run-flatpak-steam-inside-moonshines-compositor)
  - [Run Flatpak Bottles inside Moonshine's compositor](#run-flatpak-bottles-inside-moonshines-compositor)
- **Controllers and profiles**
  - [Keep the stream's gamepads away from the desktop](#keep-the-streams-gamepads-away-from-the-desktop)
  - [A remapper for the client's controllers](#a-remapper-for-the-clients-controllers)
  - [Requirements of the sandbox](#requirements-of-the-sandbox)
  - [Use another Steam account in the stream](#use-another-steam-account-in-the-stream)
- **Games**
  - [Run games in high-performance mode](#run-games-in-high-performance-mode)
  - [Use Gamescope with the client's resolution](#use-gamescope-with-the-clients-resolution)
- **Host**
  - [Prevent the host from suspending while streaming](#prevent-the-host-from-suspending-while-streaming)
  - [Run a desktop environment for a full remote desktop](#run-a-desktop-environment-for-a-full-remote-desktop)
- **Troubleshooting and tools**
  - [Debug a failing application](#debug-a-failing-application)
  - [Watch per-frame timings from another program](#watch-per-frame-timings-from-another-program)
  - [Open the control panel through a reverse proxy](#open-the-control-panel-through-a-reverse-proxy)
  - [Pair a client from the command line](#pair-a-client-from-the-command-line)

## Steam and launchers

### Close a desktop Steam before streaming Steam

#### How to

Add a `pre_command` that shuts down a desktop Steam and waits (up to 30 seconds) until it exits:

```toml
[[application]]
title = "Steam"
command = ["/usr/bin/steam", "-steamos3", "steam://open/bigpicture"]
steam_integration = true
pre_command = [
    ["/usr/bin/bash", "-c", "if pgrep -x steam >/dev/null; then /usr/bin/steam -shutdown &>/dev/null; for i in $(seq 1 30); do ! pgrep -x steam >/dev/null && break; sleep 1; done; fi"],
]
```

#### Details

Steam allows only one instance for each user. If Steam runs on your desktop, Moonshine's launch goes to that instance, and Big Picture opens on the desktop instead of in the stream ([#134](https://github.com/hgaiser/moonshine/issues/134)).
This closes your desktop Steam when a stream starts.

Pre and post commands run outside the [sandbox](#keep-the-streams-gamepads-away-from-the-desktop), so they can see the desktop's Steam. You can also give the application a [profile](#use-another-steam-account-in-the-stream): then the two Steam clients do not see each other, and the desktop's Steam can stay open.
Moonshine logs a warning when it starts a Steam application without a profile while Steam runs on the desktop.

### Close a desktop Lutris before streaming a Lutris game

#### How to

Lutris has no command to quit, so stop its process before the stream starts:

```toml
[[application_scanner]]
type = "lutris"
command = ["/usr/bin/lutris", "lutris:rungame/{slug}"]
pre_command = [
    ["/usr/bin/bash", "-c", "pkill -f 'python[^ ]* [^ ]*bin/[l]utris'; for i in $(seq 1 30); do ! pgrep -f 'python[^ ]* [^ ]*bin/[l]utris' >/dev/null && break; sleep 1; done"],
]
```

The same `pre_command` works on an `[[application]]` that runs a Lutris game.

#### Details

Lutris allows only one instance too ([#233](https://github.com/hgaiser/moonshine/issues/233)). If Lutris is open on your desktop, the game starts on the desktop, outside the stream.
Lutris runs as `python3 /usr/bin/lutris` (or `/app/bin/lutris` in the Flatpak), so `pgrep -x lutris` does not find it.
The pattern matches the Python interpreter followed by the Lutris script. The `[l]` keeps it from matching the `bash -c` command that contains it.

### Run Flatpak Steam inside Moonshine's compositor

#### How to

Wrap the `command` with `dbus-run-session`:

```toml
[[application]]
title = "Steam Flatpak"
command = [
    "dbus-run-session", "--",
    "flatpak", "run", "com.valvesoftware.Steam",
    "steam://open/bigpicture",
]
steam_integration = true
```

For the Steam application scanner:

```toml
[[application_scanner]]
type = "steam"
library = "$HOME/.var/app/com.valvesoftware.Steam/.local/share/Steam"
command = [
    "dbus-run-session", "--",
    "flatpak", "run", "com.valvesoftware.Steam",
    "steam://rungameid/{game_id}",
]
```

#### Details

Flatpak asks the desktop portal on your D-Bus session bus how to set up the sandbox. The portal gives it the Wayland and X11 sockets of your desktop, not the `WAYLAND_DISPLAY` and `DISPLAY` that Moonshine sets, so Steam opens on your desktop.
`dbus-run-session` starts a new session bus without the portal, so Flatpak uses Moonshine's environment.

### Run Flatpak Bottles inside Moonshine's compositor

#### How to

Wrap the commands with `dbus-run-session`, as for [Flatpak Steam](#run-flatpak-steam-inside-moonshines-compositor):

```toml
[[application_scanner]]
type = "bottles"
command = [
    "dbus-run-session", "--",
    "flatpak", "run", "--command=bottles-cli", "com.usebottles.bottles",
    "run", "-b", "{bottle}", "--program-id", "{program_id}",
]
umu_command = [
    "dbus-run-session", "--",
    "flatpak", "run", "--command=bottles-cli", "com.usebottles.bottles",
    "umu", "run", "--game", "{umu_game}",
]
```

#### Details

The cause is the same as for Flatpak Steam: without `dbus-run-session`, the game opens on your desktop.

## Controllers and profiles

### Keep the stream's gamepads away from the desktop

#### How to

Moonshine starts every application in a sandbox, so a game sees only the stream's gamepads. To also keep the stream's gamepads away from the desktop:

1. Check that the rules `60-moonshine.rules` and `72-moonshine-isolation.rules` are installed. The packages install them. For a build from source, see [BUILDING.md](BUILDING.md).
2. Run Moonshine as the service. The service runs Moonshine in a group of its own for your user, `moonshine-<user>`, which systemd makes while the service runs, and the rule gives the stream's gamepads to that group and nobody else: not to your own desktop programs, and not to another user's Moonshine.
3. Run `moonshine healthcheck`. The "Sandbox" and "Gamepad isolation" checks must pass.

To give an application the computer's own controllers too, set `host_gamepads = true` on it, or turn on "The computer's own controllers" in the control panel.

#### Details

Moonshine creates a virtual gamepad for each controller of the client. Without isolation, these are normal devices: every program of the user can open them, and the computer's own controllers reach the stream's game too ([#38](https://github.com/hgaiser/moonshine/issues/38), [#240](https://github.com/hgaiser/moonshine/issues/240)).

These parts work together:

- **The sandbox.** The application runs in a bubblewrap sandbox. It gets the computer's devices, but its `/dev/input` starts empty, and it does not get `/dev/uhid` or the `hidraw` nodes of controllers. A small helper process mounts each gamepad of the stream into it when the client connects the controller, and removes it again. So the game sees only the stream's gamepads. SDL and Steam find them as normal controllers ("Xbox One Controller", "DualSense Wireless Controller").
- **The uinput proxy.** In the sandbox, `/dev/uinput` is a proxy that Moonshine serves (a CUSE device). Steam Input creates its virtual controllers through it. Moonshine marks these devices as the stream's, so they come into the sandbox, and not to the desktop.
- **The udev rules.** Every device of a stream carries a tag at the start of its `phys`: `moonshine/<user ID>/<session>/`. The rule removes the `uaccess` tag from such a device, so logind does not give it to the user at the desktop, and gives it by an ACL to the group of that user's Moonshine, `moonshine-<user>` (the unit `moonshine-group@.service` has systemd make it), or to the user where there is no such group. The game in the sandbox inherits the group from Moonshine.
- **Nothing comes into the sandbox for its tag alone.** A tag is whatever a device's maker wrote, and any user who may make an input device can write another user's. So the sandbox gets the client's gamepads by Moonshine's own word of which it made, the devices an application made through the uinput proxy by the proxy's word, and a [remapper](#a-remapper-for-the-clients-controllers)'s gamepad by the remapper's.
- **The sandbox's own list of raw HID devices.** SDL, which Steam and most games find gamepads with, lists raw HID devices from `/sys/class/hidraw` and opens their nodes in `/dev`. Without udev, as in a container, it looks again only when a `hidraw` node comes or goes in `/dev`; a device it lists and cannot open it never tries again, and one it has open it keeps for as long as the device is listed. The kernel's list has every device of the host, so in the sandbox that directory is the sandbox's own: a link for each raw node the sandbox has, made after the node is there and removed before it goes.

Limits:

- When you run Moonshine yourself (not as the service), there is no group of its own for it: the stream's gamepads are then your user's, and the desktop's games get them too. Your user must be in the `moonshine` group for the uinput proxy.
- Without access to `/dev/cuse` (the `moonshine` group and the `cuse` kernel module), applications in the sandbox cannot create input devices, and Steam Input cannot make its virtual controllers. Moonshine logs a warning.
- The sandbox is not a security boundary. The application still has your files and your session bus.

### A remapper for the client's controllers

A remapper is a program on the host that reads the client's controllers and makes a controller of its own for the game: one that merges two controllers into one, say, or changes what the buttons do. It runs outside the sandbox, as your user, and Moonshine works with it over a socket.

#### How to

Set the remapper's socket in the configuration:

```toml
[sandbox]
remapper = "/run/user/1000/ctrlassist/moonshine.sock"
```

With no remapper running, or once it has gone, the application gets the client's controllers as usual. Moonshine tries the socket again each second, and at once when it appears. A service at the socket that refuses the session, or that is no remapper, it asks again each half minute, and at once when the socket is made anew.

#### Details

The remapper is a [Varlink](https://varlink.org) service on that socket, which Moonshine connects to when it makes a sandbox:

```varlink
interface io.github.ctrlassist.Remapper

# A session, and the tag its devices carry at the start of their phys. It lasts as long as
# the connection it was begun on, which the three calls below are made on.
method Begin(tag: string) -> ()
# A controller has come, with the address its input device reports. It is held back until
# Watch says whose it is.
method Pad(index: int, address: string) -> ()
# A device node of that controller, open: the fd'th descriptor passed beside the call is on it.
method Node(index: int, path: string, fd: int) -> ()
# That controller has gone.
method Gone(index: int) -> ()
# What changes for the session with that tag, a reply for each change: a controller, by its
# index in the session, that the remapper has or has no more, or a node of a controller it
# made for the session, which the sandbox gets every node of.
# [Supports 'more' flag]
method Watch(tag: string) -> (pad: ?(index: int, claimed: bool), output: ?string)

# No session was begun on the connection, or none has the tag.
error NoSession ()
```

- A connection whose replies stream takes no further call, so Moonshine makes two: one it calls `Begin`, `Pad`, `Node` and `Gone` on, the last three one way, and one for `Watch`.
- A descriptor is passed as systemd's services pass one, as ancillary data (`SCM_RIGHTS`) with the first byte of its call.
- A reply of `Watch` with `pad` and `claimed` keeps that controller out of the sandbox; with `claimed` false, the sandbox gets it.
- The stream's controllers are closed to your user (see [above](#keep-the-streams-gamepads-away-from-the-desktop)), so Moonshine hands the remapper each node open.
- A controller the remapper does not answer for within half a second goes to the application. If the remapper claims it later, it is taken out again.
- A remapper gives its own controller the session's tag at the start of its `phys`, so that the udev rule closes it like the stream's own.

### Requirements of the sandbox

Moonshine needs bubblewrap (`bwrap`), and bubblewrap needs unprivileged user namespaces. Moonshine does not start when it cannot make a sandbox, and a sandbox in it (Steam's games run in one). `moonshine healthcheck` shows the cause.

- **Ubuntu 23.10 and later** restrict user namespaces with AppArmor. The `.deb` installs an AppArmor profile for Moonshine (`/etc/apparmor.d/moonshine`). For another installation, install `dist/moonshine.apparmor` as `/etc/apparmor.d/moonshine`, change `/usr/bin/moonshine` in it to the path of your binary, and load it with `sudo apparmor_parser -r /etc/apparmor.d/moonshine`.
- **Other distributions** allow user namespaces by default. If yours does not, set `kernel.unprivileged_userns_clone = 1` (Debian before 11) or raise `user.max_user_namespaces`.

The sandbox has some effects on applications:

- Programs that need setuid or file capabilities do not work in it, because bubblewrap sets `NO_NEW_PRIVS`. Examples are `sudo`, `pkexec`, snap applications, and the capabilities of `gamescope`. Pre and post commands run outside the sandbox, so they can use `sudo` and `pkexec`.
- AppImages cannot mount themselves (that needs the setuid `fusermount`). Moonshine sets `APPIMAGE_EXTRACT_AND_RUN=1`, so an AppImage extracts itself to a temporary folder at each start. For a large AppImage, that is slow: extract it once with `--appimage-extract`, and use `squashfs-root/AppRun` as the command.
- When Moonshine stops, the application in the sandbox stops too.

### Use another Steam account in the stream

#### How to

Give the application a profile:

```toml
[[application]]
title = "Steam (Alice)"
command = ["/usr/bin/steam", "-steamos3", "steam://open/bigpicture"]
steam_integration = true
profile = "alice"
```

The first stream starts a new Steam: it downloads its files (about 3 GB) and asks for a login. Log in in the stream. Steam keeps the login in the profile.

To list the profile's own games, add a Steam scanner with the same profile:

```toml
[[application_scanner]]
type = "steam"
library = "~/.local/share/Steam"
command = ["/usr/bin/steam", "-steamos3", "-bigpicture", "steam://rungameid/{game_id}"]
profile = "alice"
```

The other scanners also have a `profile`, for example for a Heroic with another Epic account. See [SCANNERS.md](SCANNERS.md#profiles).

The control panel shows the profiles on the Applications page, with their size. You can delete a profile there. That deletes its folder, with its login, its settings, its games, and saved games that are not in the cloud.

#### Details

A profile is a home folder of its own: `~/.local/share/moonshine/profiles/<name>`. The sandbox mounts it over your home folder, with its own `/tmp` and `/dev/shm`. So the profile's Steam and the desktop's Steam do not see each other, and person A can stream with their own account while person B uses Steam on the desktop.

- A profile has its own Steam library. Each profile downloads its games again.
- Steam lets one account play one game at a time. Two clients at the same time need two accounts.

## Games

### Run games in high-performance mode

#### How to

Install the `gamemode` package and add your user to the `gamemode` group: `sudo usermod -aG gamemode $USER`.
Then set the Steam launch option of a game (or the global launch option) to:

```
gamemoderun %command%
```

Do **not** use `gamemoderun` on Steam itself in Moonshine's configuration. It preloads a library into Steam and all its child processes, which can stop the session from launching.

#### Details

[GameMode](https://github.com/FeralInteractive/gamemode) applies temporary system optimizations (CPU governor, I/O priority, scheduler) while a game runs.
Without the `gamemoded` daemon or the `gamemode` group, `gamemoderun` starts the game without optimizations and shows no error. Check the daemon with `gamemoded -t`.

### Use Gamescope with the client's resolution

#### How to

Set the Steam launch option of the game to:

```
moonshine-gamescope -- %command%
```

`moonshine-gamescope` ships with Moonshine. In a stream, it runs the game in fullscreen Gamescope at the resolution and frame rate of the client. Outside a stream, it runs the game as it is, so the same launch option also works on the desktop.

- Extra Gamescope arguments go before the `--`, for example `moonshine-gamescope --hdr-enabled -- %command%`.
- For an application's `command`, use `["moonshine-gamescope", "--", "/path/to/game"]`.
- If the command is not found, use its full path: `/usr/bin/moonshine-gamescope` for the packages, or `/opt/moonshine/bin/moonshine-gamescope` for the tarball.

To change the Gamescope command, write it out yourself. Moonshine sets `MOONSHINE_CLIENT_WIDTH`, `MOONSHINE_CLIENT_HEIGHT` and `MOONSHINE_CLIENT_FRAMERATE` for the applications it launches. For example, this renders at 1.5 times the client resolution (supersampling):

```
/usr/bin/gamescope -f -W "$MOONSHINE_CLIENT_WIDTH" -H "$MOONSHINE_CLIENT_HEIGHT" -w $((MOONSHINE_CLIENT_WIDTH * 3 / 2)) -h $((MOONSHINE_CLIENT_HEIGHT * 3 / 2)) -r "$MOONSHINE_CLIENT_FRAMERATE" -- %command%
```

#### Details

Gamescope can also fix games that have focus or scaling problems directly in Moonshine's compositor, because it gives them its own window and input handling.
X11 games (including Proton games) show inside Gamescope. Native Wayland games may not.

## Host

### Prevent the host from suspending while streaming

#### How to

The packaged service does this for you: Moonshine keeps the computer awake during each stream.
To turn this off, turn off "Keep the computer awake while streaming" in the control panel, or set `inhibit_sleep = false` at the top of `config.toml`.

If you run Moonshine outside the service (for example with `cargo run`), add your user to the `moonshine` group:

```sh
sudo usermod -aG moonshine $USER
```

#### Details

Moonshine asks logind for a sleep inhibitor when a stream starts, and releases it when the stream ends. This is what `systemd-inhibit` does.
Moonshine runs without a login session, so logind refuses unless polkit allows it. The polkit rule that comes with Moonshine (`50-moonshine-inhibit-sleep.rules`) allows it for processes in the `moonshine` group.
The service unit runs Moonshine with this group (`SupplementaryGroups=moonshine`), so your user does not have to be a member. Polkit gets the groups of the process from the D-Bus daemon (dbus-daemon 1.14 or later, or dbus-broker 23 or later).
The packages create the group and install the rule. For a build from source, see [BUILDING.md](BUILDING.md).
If Moonshine cannot get the inhibitor, it logs a warning, and streaming still works. `moonshine healthcheck` shows the result in its "Sleep inhibit" check. Run from a terminal, this check fails if your user is not in the group, even when the service works.

### Run a desktop environment for a full remote desktop

#### How to

Add the desktop environment as an application. For example, for COSMIC:

```toml
[[application]]
title = "COSMIC Desktop"
command = ["/usr/bin/start-cosmic"]
env = { COSMIC_BACKEND = "winit" }
```

Other compositors work the same way, for example `["/usr/bin/sway"]`.

#### Details

- Leave `steam_integration` off. With it on, only Steam windows get focus and keyboard input.
- Run the nested compositor as a Wayland client, not as an X11 client. Moonshine gives a Wayland window the resolution of the stream, but it keeps an X11 window at the size the window asks for. The X11 backend of COSMIC asks for 1280x800, so the desktop stays at that size. `COSMIC_BACKEND = "winit"` makes COSMIC use its Wayland backend.

## Troubleshooting and tools

### Debug a failing application

#### How to

Send the output of the application to the systemd journal. By default, Moonshine discards it:

```toml
[[application]]
title = "Steam"
command = ["/usr/bin/steam", "-steamos3", "steam://open/bigpicture"]
steam_integration = true
stdout = "journal"
stderr = "journal"
```

Then read the application's lines: they have the application's title as their identifier. Add `-f` to follow them while you launch again:

```sh
journalctl -t Steam -e
```

#### Details

`stdout` and `stderr` are also available on `[[application_scanner]]` tables.
They accept these values: `null` (the default), `journal`, `inherit` (Moonshine's own output), `file:/path/to/log.txt`, `append:/path/to/log.txt` and `truncate:/path/to/log.txt`. Without systemd's journal, `journal` is Moonshine's own output.

### Watch per-frame timings from another program

#### How to

Turn on the statistics socket in your configuration and restart Moonshine:

```toml
[stats]
socket = "$XDG_RUNTIME_DIR/moonshine/stats.sock"
```

Then read it, for example with `socat - UNIX-CONNECT:$XDG_RUNTIME_DIR/moonshine/stats.sock`.

#### Details

The socket sends one JSON object per line: `stream_started`, then one `frame` for each encoded frame with the time of each pipeline stage in microseconds, then `stream_stopped`.
Only the user that runs Moonshine can open the socket. [`src/stats_socket.rs`](src/stats_socket.rs) describes the format.

### Open the control panel through a reverse proxy

#### How to

Add the name of the proxy to `allowed_hosts`, and add the address of the proxy to `allowed_networks`:

```toml
[ui]
allowed_networks = ["127.0.0.1/32", "::1/128", "192.168.1.10/32"]
allowed_hosts = ["moonshine.example.com"]
```

#### Details

The control panel only answers to an IP address, `localhost` or the name of this computer. `allowed_hosts` adds more names.

The control panel then sees the address of the proxy, not the address of the browser. So anyone who can reach the proxy can open the control panel. Put authentication on the proxy, or only make it reachable from networks you trust.

A reverse proxy forwards the page, but not the browser stream (UDP). The browser connects to this computer directly for the stream, at the address that the proxy connected to. If the browser must use another address or name, set it in `stream_host`:

```toml
[ui]
stream_host = "gaming-pc.example.com"
```

The browser must reach UDP port 47990 at that address.

### Pair a client from the command line

#### How to

When Moonlight shows a PIN, send it to Moonshine:

```sh
curl -X POST "http://localhost:47989/submit-pin" -d "pin=<PIN>"
```

#### Details

The PIN goes to the pairing request that waits for one. If no request waits, Moonshine answers 404. If several requests wait, it answers 409: then add the `uniqueid=<id>` of one of them (the pairing page and the log show it).

This does the same as the Clients page of the control panel or the page at http://localhost:47989/pin . It is useful on a host without a browser, for example over SSH.
