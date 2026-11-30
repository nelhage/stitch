# `stitch`: Resilient, roamable, `ssh`

Run `stitch ssh HOST`, and it behaves exactly like `ssh HOST`, except that your session recovers transparently with no loss of data or disruption to the remote process after a networking migration. You can close your laptop and go home, and when you open it up again, the connection will recover transparently with no data loss or disruption.

All of your local terminal features, such as scrollback, clipboard integration, or mouse reporting, will work normally.

Unlikely [some other tools](#comparison), `stitch` runs **entirely** over `ssh`. It requires no additional firewall or networking configuration, and it does not open up any new authentication mechanisms. `stitch` is designed to work almost anywhere that `ssh` does, and to be easy to audit or reason about from a security perspective.

## Installation

You will need to install `stitch` on both the client and on the server you are connecting to.

On each machine, run

```console
curl -fsSL https://raw.githubusercontent.com/nelhage/stitch/main/scripts/install.sh | sh
```

If run as root, the install script will install the `stitch` binary into `/usr/local/bin`. Otherwise, it uses `$XDG_BIN_HOME`, falling back to `~/.local/bin`. You can specify an alternate destination using:

```console
curl -fsSL https://raw.githubusercontent.com/nelhage/stitch/main/scripts/install.sh | \
  sh --dir ~/bin/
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

Note that `stitch` requires that you can log into `HOST` without having to enter anything on the terminal -- e.g. you need some authentication mechanism other than typing a password. `ssh` keys are the most common approach with this property, but `ssh` certificates or `GSSAPI` or other exotic approaches should also work.

### A note about `$PATH`

`stitch` needs to be able to find the remote `stitch` binary. By default, it looks in `$PATH`; however, since `stitch` runs a noninteractive login, this will typically be the system default `$PATH`, without any additions configured from your dotfiles. You can see what that value is by using `ssh HOST 'echo $PATH'`.

If you have `stitch` installed outside of those paths, you have a few options:

- Tell `stitch` where to find the remote binary:

   ```
   stitch ssh --remote-stitch /path/to/remote/stitch ...
   ```

- Add directories to your `$PATH` even for noninteractive sessions.

    For `zsh`, you can achieve this by editing `$PATH` in `.zshenv`, instead of `.zshrc`. On Ubuntu and some other Linux distributions, you may be able to edit `/etc/environment`. On macOS, you can add a file to `/etc/paths.d/`. For other environments, consult your operating system and/or shell documentation.

## How it works

`stitch` works by using a **nested** `ssh` approach; every `stitch ssh` session runs at least two `ssh` invocations.

The "inner" layer uses a sequence of noninteractive `ssh` sessions as the transport layer, and establishes a single reliable bytestream on top of them.

On session initiation, the server starts a `stitch` process, which detaches so as to survive the closing of the `ssh` session, and then client and server start communicating over the initial `ssh`. When the initial `ssh` terminates, or we otherwise detect its failure, the client launches a new `ssh` command, which connects to the **same** persistent `stitch` process by way of a UNIX socket in `$XDG_RUNTIME_DIR`.

Over each `ssh` channel, the two ends speak a simple framed protocol which communicates absolute byte offsets in the overall stream, and provides for flow control and acknowledgement. Each side buffers sent data until it is acknowledged, and will re-send unacked data following a resume onto a new channel. Collectively, this provides the abstraction of a stable, in-order, reliable bytestream which can roam network interruptions and client migrations.

Then, in order to provide the final user-visible interface, we run a second, "outer", `ssh` over this bytestream (using `ssh`'s `ProxyCommand`). The server `stitch` process connects to the `ssh` server (by default, it uses the same address that was used to reach it), and proxies that TCP stream over the above-described reliable bytestream.

This architecture has the downside of doubly-encrypting all data, but it has the advantage of opening virtually no new attack surface compared to `ssh` itself, and requiring no additional network or firewall configuration.

For a full design document, see [doc/stitch.md](doc/stitch.md).

## <a name="comparison">Comparisons with other tools</a>

`stitch` is far from the first entry in the "roamable remote shell access" space. However, I believe that it provides a novel set of properties and tradeoffs. Here, I will explore those properties, and compare and contrast with three other preëxisting solutions – [mosh], [Eternal Terminal][et], and [tmux] over vanilla `ssh`.

### Networking and security model

As mentioned, `stitch` runs **all** traffic over `ssh`, and uses `ssh` for authentication. This gives `stitch` a similar security model to `ssh`+tmux: it creates no additional externally-useful credentials, and access to the running session is mediated via a UNIX domain socket on disk.

`mosh` and Eternal Terminal both use `ssh` for connection establishment, but then shift to running traffic over (distinct) custom protocols. Those protocols (and the codebases implementing them) have received much less attention than `ssh` and may be less well-trusted by security teams.

In addition, in both tools, connecting to an established session is gated by a per-session secret key. Clients may reconnect to that session -- potentially after an arbitrarily long period of time -- without re-establishing their identity or credentials to the "normal" login mechanisms. Thus, they effectively "extend" the lifetime of an `ssh` session, in a way that poses difficulties for monitoring and understanding a node's security posture.

Using tmux over vanilla `ssh` obviously also inherits `ssh`'s security model, but does not provide transparent resumption after network disconnects.

### Local terminal features

With both `stitch` and Eternal Terminal, output from your session arrives directly at your local terminal emulator. Terminal scrollback works normally, as do any advanced terminal features mediated via ANSI escape extensions (e.g. the kitty keyboard protocol or terminal clipboard access).

Both `mosh` and `tmux` implement terminal emulators, requiring that the program support any terminal emulator features, and pass it through if necessary. Both of them have relatively wide support for modern features, but may require configuration or may not work properly with all advanced features.

### Terminal blocking for disconnected sessions

The flipside of the above: with both `stitch` and Eternal Terminal, while the client is offline/disconnected, terminal output is buffered on the server, and when the buffer fills up, writes to the terminal will block.

Thus, a long-running program which (e.g.) logs to standard output will eventually block and stop making progress if the client goes offline for a long period of time.

`mosh` and `tmux` handle output locally to the server, and can absorb arbitrary quantities of output without causing the terminal to block.

### `stitch` vs `mosh`

- `mosh` operates a custom protocol over UDP, and requires that the network permit UDP traffic over a certain port range.
- `mosh`


### `ssh` compatibility

`stitch ssh` is compatible with the interface of `ssh(1)`, or `stitch` can be configured via `ssh_config` so that (e.g.) `ssh my-host.stitch` runs over `stitch`.

This feature allows tools that operate over `ssh`, such as [VS Code Remote Development][vs-code-remote] or other remote editors, to operate over `stitch`, and inherit the transparent reconnection behavior.

[vs-code-remote]: https://code.visualstudio.com/docs/remote/remote-overview
[mosh]: https://mosh.org/
[tmux]: https://tmux.app/
[et]: https://eternalterminal.dev/
