# `stitch`: Resilient, roamable, `ssh`

`stitch` behaves just like `ssh`, except that it recovers transparently after a network failure or a roaming client. You can `stitch ssh` into a server at the office, close your laptop and go home, and when you open it up again, the connection will recover transparently with no data loss or disruption.

Importantly, unlikely [some other tools](#comparison), `stitch` runs **entirely** over `ssh`. It requires no additional firewall or networking configuration, and it does not open up any new authentication mechanisms. `stitch` is designed to work almost anywhere that `ssh` does, and to be easy to audit or reason about from a security perspective.

## Installation

You will need to install `stitch` on both the client and on the server you are connecting to.

On each machine, run

```sh
curl -fsSL https://raw.githubusercontent.com/nelhage/stitch/main/scripts/install.sh | sh
```

If run as root, the install script will install the `stitch` binary into `/usr/local/bin`. Otherwise, it uses `$XDG_BIN_HOME`, falling back to `~/.local/bin`. You can specify an alternate destination using:

```sh
curl -fsSL https://raw.githubusercontent.com/nelhage/stitch/main/scripts/install.sh | sh --dir ~/bin/
```


If you prefer, you can also download prebuilt binaries manually from [the release page][release], or build from source.

[release]: https://github.com/nelhage/stitch/releases

## Usage

Run

```sh
stitch ssh HOST [SSH-ARGS]
```

(`SSH-ARGS` will be passed directly to the underlying `ssh`).

If everything is working properly, you should get an `ssh` connection to `HOST`, but if you close your laptop or move between networks, the connection should recover within 30s or less.

### A note about `$PATH`

`stitch` needs to be able to find the remote `stitch` binary. By default, it looks in `$PATH`; however, since `stitch` runs a noninteractive login, this will typically be the system default `$PATH`, without any additions configured from your dotfiles. You can see what that value is by using `ssh HOST 'echo $PATH'`.

If you have `stitch` installed outside of those paths, you have a few options:

- Tell `stitch` where to find the remote binary:

   ```
   stitch ssh --remote-stitch /path/to/remote/stitch ...
   ```

- Add directories to your `$PATH` even for noninteractive sessions.

    For `zsh`, you can achieve this by editing `$PATH` in `.zshenv`, instead of `.zshrc`. For other shells, consult your shell documentation.

## How it works

## <a name="comparison">Comparisons with other tools</a>

- `stitch` vs `mosh`
  - No additional ports or firewall rules
  - Local scrolling works normally
  - All terminal features work normally
  - Somewhat slower recovery/reconnect after failure
  - Remote program may block while your connection is offline


- `stitch` vs `ssh`+`tmux`
  - Local scrolling works normally
  - All terminal features work normally
  - Reconnection happens automatically, without intervention
  - Remote program may block while your connection is offline

- `stitch` vs [Eternal Terminal][et]
  - `stitch` is architecturally most similar to `EternalTerminal`
  - `stitch` contains no authentication or cryptography itself, and delegates the entire security layer to `ssh`
  - `stitch` does not require an additional port
  - `stitch` can be used as a drop-in replacement for tools which operate over `ssh` (e.g. [VS Code Remote Development][vs-code-remote]).

[vs-code-remote]: https://code.visualstudio.com/docs/remote/remote-overview
[et]: https://eternalterminal.dev/
