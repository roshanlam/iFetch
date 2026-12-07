"""``ifetch setup`` - everything a first run needs, asked once, in order.

Before this existed, getting to a first download meant exporting an
environment variable, running a second program to store the password, and
knowing which of three commands would ask for the two-factor code. Each step
was documented and each was a place to get stuck. This does all of it:

1. asks for the Apple Account email and remembers it;
2. asks for the password and stores it in the system keyring;
3. signs in, prompting for the six-digit code;
4. says what to type next.

It is safe to run again at any time, for instance after changing the password.
"""

from __future__ import annotations

import argparse
import getpass
import os
import shutil
import sys
from typing import Any, Callable, Optional, Sequence

from . import config

EXIT_OK = 0
EXIT_FAILED = 1
EXIT_USAGE = 2


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ifetch setup",
        description="Set iFetch up in one go: remember your Apple Account, store "
                    "its password in the system keyring, and sign in.",
    )
    parser.add_argument("--email", help="Apple Account email (asked for if omitted)")
    parser.add_argument("--region", choices=["global", "china"], default=None,
                        help="Use 'china' for a China Mainland Apple Account")
    return parser


def _keyring_store(email: str, password: str) -> None:
    from pyicloud import utils

    utils.store_password_in_keyring(email, password)


def _keyring_has(email: str) -> bool:
    try:
        from pyicloud import utils

        return bool(utils.password_exists_in_keyring(email))
    except Exception:  # noqa: BLE001 - no keyring backend is an answer, not a crash
        return False


def _sign_in(email: str, region: Optional[str]) -> int:
    from . import auth_cli

    argv = ["renew", "--reset", "--email", email]
    if region:
        argv += ["--region", region]
    return auth_cli.main(argv)


def path_hint(executable: Optional[str] = None, which: Callable[[str], Optional[str]] = shutil.which) -> Optional[str]:
    """What to add to PATH when ``ifetch`` was installed somewhere the shell
    does not look - the usual result of ``pip install`` with a framework Python."""
    if which("ifetch"):
        return None
    folder = os.path.dirname(os.path.abspath(executable or sys.argv[0]))
    if not os.path.exists(os.path.join(folder, "ifetch")):
        folder = os.path.dirname(sys.executable)
    return folder


def run(
    args: argparse.Namespace,
    stdout: Any,
    ask: Callable[[str], str] = input,
    ask_secret: Callable[[str], str] = getpass.getpass,
    store: Callable[[str, str], None] = _keyring_store,
    has_password: Callable[[str], bool] = _keyring_has,
    sign_in: Callable[[str, Optional[str]], int] = _sign_in,
) -> int:
    def say(text: str = "") -> None:
        print(text, file=stdout)

    saved = config.load()
    region = args.region or saved.get("region")
    known = args.email or os.environ.get("ICLOUD_EMAIL") or saved.get("email") or ""

    say("iFetch setup")
    say("============")
    say()
    say("Step 1 of 3 - your Apple Account")
    email = args.email or ask(f"  Email{f' [{known}]' if known else ''}: ").strip() or known
    if "@" not in email:
        say("  That is not an email address. Run 'ifetch setup' again.")
        return EXIT_USAGE

    say()
    say("Step 2 of 3 - your password")
    say("  It is stored in this computer's keyring, never in a file, and is only")
    say("  ever sent to Apple.")
    prompt = "  Password: "
    if has_password(email):
        prompt = "  Password (press Return to keep the one already stored): "
    for attempt in range(3):
        password = ask_secret(prompt)
        if password:
            try:
                store(email, password)
            except Exception as exc:  # noqa: BLE001 - explain, do not traceback
                say(f"  Could not store the password in the keyring: {exc}")
                say("  On a machine with no keyring (a server, Docker), use")
                say("  --password-command instead; see docs/docker.md.")
                return EXIT_FAILED
        elif not has_password(email):
            say("  A password is needed to sign in.")
            continue

        say()
        say("Step 3 of 3 - signing in")
        say("  Apple will send a six-digit code to your devices.")
        code = sign_in(email, region)
        if code == EXIT_OK:
            break
        if attempt < 2:
            say()
            say("  Signing in did not work. If the password was mistyped, enter it")
            say("  again; otherwise press Ctrl-C and see the message above.")
            prompt = "  Password: "
    else:
        return EXIT_FAILED

    path = config.save(email=email, region=region if region and region != "global" else None)
    say()
    say(f"Done. {email} is remembered in {path}.")
    say()
    say("Try it:")
    say("  ifetch Documents ~/icloud-backup     download a folder")
    say("  ifetch serve                         use it in a browser")
    say("  ifetch serve --phone                 link the iFetch iPhone app")
    hint = path_hint()
    if hint:
        say()
        say("One more thing: your shell cannot find the 'ifetch' command yet.")
        say("Add this line to ~/.zshrc (or ~/.bashrc), then open a new terminal:")
        say(f'  export PATH="{hint}:$PATH"')
    return EXIT_OK


def main(argv: Optional[Sequence[str]] = None, stdout: Any = None) -> int:
    stream = stdout if stdout is not None else sys.stdout
    args = build_parser().parse_args(list(argv) if argv is not None else None)
    try:
        return run(args, stream)
    except (KeyboardInterrupt, EOFError):
        print("\nSetup cancelled. Nothing was changed after the last completed step.", file=sys.stderr)
        return 130


if __name__ == "__main__":
    raise SystemExit(main())
