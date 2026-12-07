import argparse
import io
import json
import os

import pytest

from ifetch import config, serve_cli, setup_cli


# -- remembered settings ------------------------------------------------------

def test_saved_email_is_applied_unless_one_is_already_given():
    config.save(email="me@example.com", region="china")
    env = {}
    config.apply_defaults(env)
    assert env["ICLOUD_EMAIL"] == "me@example.com"
    assert env["ICLOUD_REGION"] == "china"

    explicit = {"ICLOUD_EMAIL": "other@example.com"}
    config.apply_defaults(explicit)
    assert explicit["ICLOUD_EMAIL"] == "other@example.com"


def test_missing_or_damaged_config_is_treated_as_empty():
    assert config.load() == {}
    config.config_path().write_text("{not json")
    assert config.load() == {}
    env = {}
    config.apply_defaults(env)
    assert "ICLOUD_EMAIL" not in env


def test_saving_none_forgets_a_value_and_nothing_secret_is_written():
    config.save(email="me@example.com", region="china")
    config.save(region=None)
    assert json.loads(config.config_path().read_text()) == {"email": "me@example.com"}


def test_certificate_bundle_is_supplied_only_when_python_has_none(monkeypatch):
    class Paths:
        cafile = None
        capath = None
    monkeypatch.setattr(config.ssl, "get_default_verify_paths", lambda: Paths)
    env = {}
    config.ensure_certificates(env)
    assert os.path.exists(env["SSL_CERT_FILE"])

    chosen = {"SSL_CERT_FILE": "/my/own.pem"}
    config.ensure_certificates(chosen)
    assert chosen["SSL_CERT_FILE"] == "/my/own.pem"


# -- ifetch setup -------------------------------------------------------------

def run_setup(answers, secrets, sign_in_results, stored=None, already=False, email=None):
    out = io.StringIO()
    stored = {} if stored is None else stored
    answers, secrets, results = iter(answers), iter(secrets), iter(sign_in_results)
    calls = []

    def sign_in(address, region):
        calls.append((address, region))
        return next(results)

    code = setup_cli.run(
        argparse.Namespace(email=email, region=None), out,
        ask=lambda prompt: next(answers),
        ask_secret=lambda prompt: next(secrets),
        store=stored.__setitem__,
        has_password=lambda address: already or address in stored,
        sign_in=sign_in,
    )
    return code, out.getvalue(), stored, calls


def test_setup_stores_password_signs_in_and_remembers_the_account(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    code, text, stored, calls = run_setup(["me@example.com"], ["hunter2"], [0])
    assert code == 0
    assert stored == {"me@example.com": "hunter2"}
    assert calls == [("me@example.com", None)]
    assert config.load() == {"email": "me@example.com"}
    assert "ifetch serve --phone" in text
    assert "hunter2" not in text


def test_setup_lets_a_mistyped_password_be_entered_again(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    code, text, stored, calls = run_setup(["me@example.com"], ["wrong", "right"], [1, 0])
    assert code == 0
    assert stored["me@example.com"] == "right"
    assert len(calls) == 2


def test_setup_gives_up_after_three_failures_without_remembering_anything(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    code, _, _, calls = run_setup(["me@example.com"], ["a", "b", "c"], [1, 1, 1])
    assert code == setup_cli.EXIT_FAILED
    assert len(calls) == 3
    assert config.load() == {}


def test_setup_keeps_an_existing_password_when_return_is_pressed(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    code, _, stored, calls = run_setup(["me@example.com"], [""], [0], already=True)
    assert code == 0
    assert stored == {}
    assert len(calls) == 1


def test_setup_offers_the_remembered_email_as_the_default(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    config.save(email="me@example.com")
    code, text, _, calls = run_setup([""], ["pw"], [0])
    assert code == 0
    assert calls[0][0] == "me@example.com"


def test_setup_rejects_something_that_is_not_an_email(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    code, _, _, calls = run_setup(["nope"], [], [])
    assert code == setup_cli.EXIT_USAGE
    assert calls == []


def test_path_hint_only_when_the_command_cannot_be_found():
    assert setup_cli.path_hint(which=lambda name: "/usr/local/bin/ifetch") is None
    assert setup_cli.path_hint(executable="/opt/py/bin/ifetch", which=lambda name: None)


def test_setup_is_reachable_as_a_subcommand():
    from ifetch.cli import SUBCOMMANDS
    assert SUBCOMMANDS["setup"] == ("setup_cli", "main")


# -- ifetch serve --phone -----------------------------------------------------

class FakeServer:
    port = 8765
    token = "T" * 43
    url = f"http://127.0.0.1:8765/?t={token}"

    def serve_forever(self):
        raise KeyboardInterrupt

    def stop(self):
        pass


def serve(monkeypatch, argv, address="192.168.1.50"):
    seen = {}

    def create_server(**kwargs):
        seen.update(kwargs)
        return FakeServer()

    monkeypatch.setattr(serve_cli, "create_server", create_server)
    monkeypatch.setattr(serve_cli, "lan_address", lambda: address)
    out = io.StringIO()
    code = serve_cli.main(argv, stdout=out)
    return code, out.getvalue(), seen


def test_phone_mode_binds_the_network_and_prints_a_link_with_this_machines_address(monkeypatch):
    code, text, seen = serve(monkeypatch, ["--phone"])
    assert code == 0
    assert seen["host"] == "0.0.0.0"
    assert "192.168.1.50" in seen["allow_hosts"]
    assert f"http://192.168.1.50:8765/?t={'T' * 43}" in text
    assert "Scan Code" in text
    assert "█" in text, "a QR code should be drawn"
    assert "\x1b[" not in text, "no colour codes when the output is not a terminal"
    assert "Anyone on this network" in text


def test_without_phone_mode_nothing_is_exposed(monkeypatch):
    code, text, seen = serve(monkeypatch, [])
    assert seen["host"] == "127.0.0.1"
    assert seen["allow_hosts"] == []
    assert "192.168.1.50" not in text


def test_phone_mode_offline_explains_instead_of_starting(monkeypatch, capsys):
    code, _, seen = serve(monkeypatch, ["--phone"], address=None)
    assert code == serve_cli.EXIT_ERROR
    assert seen == {}
    assert "network connection" in capsys.readouterr().err


def test_server_prefills_the_remembered_email(monkeypatch):
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
    config.save(email="me@example.com")
    _, _, seen = serve(monkeypatch, [])
    assert seen["default_email"] == "me@example.com"
    monkeypatch.delenv("ICLOUD_EMAIL", raising=False)
