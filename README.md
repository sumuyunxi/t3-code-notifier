# T3 Code Notifier

[中文文档](README.zh-CN.md)

[Visual setup guide](https://sumuyunxi.github.io/t3-code-notifier/)

Get a phone notification when a main T3 Code thread finishes, fails, or needs your attention. Completion alerts wait for delegated and background work to settle. The notifier also alerts on approval requests, questions, and prompts to enter a secret or link an environment.

Alerts contain only the status, conversation title, and local time. The notifier reads the T3 Code database in read-only mode and leaves conversation messages and request contents on your Mac. Your chosen push service receives the alert, so use a title you are comfortable sharing with it.

The notifier is a single Python file with zero third-party dependencies.

## One-minute quick start

1. On your iPhone, install Bark, allow notifications, and open the app. Copy the example push URL or your device key. [Bark project and App Store link](https://github.com/Finb/Bark)
2. On your Mac, open Terminal and run the installer.

   ```sh
   curl -fsSL 'https://raw.githubusercontent.com/sumuyunxi/t3-code-notifier/main/install.sh' | bash
   ```

   You can also install from a clone.

   ```sh
   git clone 'https://github.com/sumuyunxi/t3-code-notifier.git'
   cd t3-code-notifier
   bash install.sh
   ```

   If you already have a local checkout, run `bash install.sh` from it.

3. Choose `bark` and paste your URL or key when prompted. Credential entry is hidden. Setup sends a test alert, saves the verified credential in a local `config.json` with mode `0600`, starts the LaunchAgent, and prints its status. Look for the test alert on your phone.

## Supported channels

| Channel | Setup choice | Credential |
| --- | --- | --- |
| Bark | `bark` | Device key or full push URL, including a self-hosted URL. [Bark](https://github.com/Finb/Bark) |
| PushPlus | `pushplus` | Push token from your account. [PushPlus](https://www.pushplus.plus/) |
| ServerChan Turbo / SC3 | `serverchan` | SendKey from either service. [SendKey instructions](https://sct.ftqq.com/docs/getting-started/sendkey/) |

## Daily commands

```sh
notifier="$HOME/Library/Application Support/T3 Notifier/notifier.py"
python3 "$notifier" --status     # Show whether alerts are enabled and the LaunchAgent status
python3 "$notifier" --disable    # Pause alerts (alias --off)
python3 "$notifier" --enable     # Resume alerts (alias --on)
python3 "$notifier" --toggle     # Switch alerts on or off
python3 "$notifier" --test       # Send a test alert
python3 "$notifier" --setup      # Change provider or credential and test it
python3 "$notifier" --install    # Install and start the LaunchAgent with the saved config
python3 "$notifier" --uninstall  # Stop and remove the LaunchAgent
```

Alerts are enabled by default. The switch takes effect without restarting the LaunchAgent. Pausing drops pending alerts and skips activity during the pause. Resuming alerts only on new activity. Enable alerts before running `--test`.

The LaunchAgent runs in your macOS login session. Uninstalling it keeps your configuration and notification history on disk. The first run records existing history so it can alert on new activity.

## Troubleshooting

- **Bark TLS timeout with Clash Verge in TUN mode.** Add `DOMAIN,api.day.app,DIRECT` ahead of broader matching rules in the active profile. For a self-hosted Bark server, use its hostname. [Clash Verge rule documentation](https://www.clashverge.dev/guide/rules.html)
- **PushPlus returns code 905.** Complete real-name verification in your PushPlus account. [PushPlus verification documentation](https://www.pushplus.plus/doc/function/verify.html)
- **The LaunchAgent stays unloaded.** Run setup from Terminal while logged in to the Mac desktop. Check `--status` and the `notifier.log` in the installation directory.
- **The test arrives but T3 Code alerts do not.** Open T3 Code Beta on this Mac, then try a new conversation. The notifier reads the local T3 Code database.

After fixing a delivery issue, run `--test` to check a saved credential or rerun `--setup` to enter a new one.

## Requirements and license

- macOS with a logged-in desktop session
- T3 Code Beta installed and run on the same Mac
- Python 3.9 or newer with SQLite JSON support. Apple-provided Python 3.9 and Homebrew Python 3.12 are supported.

[MIT License](LICENSE)
