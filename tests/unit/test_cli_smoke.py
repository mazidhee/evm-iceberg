from evm_iceberg.cli.main import app


def test_cli_registers_expected_callbacks() -> None:
    callback_names = {command.callback.__name__ for command in app.registered_commands}

    assert "extract" in callback_names
    assert "probe" in callback_names
    assert "validate" in callback_names
    assert "tables" in callback_names
    assert "query" in callback_names
    assert "replay_dlq_command" in callback_names