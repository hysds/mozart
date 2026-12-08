"""Tests for the user rules API (Figaro trigger rules)"""

import importlib
import sys
import types
from pathlib import Path
from unittest.mock import MagicMock

import pytest
from flask import Blueprint, Flask
from flask_restx import Api

PKG_DIR = Path(__file__).resolve().parents[1] / "mozart"
RULE_ID = "test-rule-id"
URL = "/api/user-rules"


def _package(name, path):
    """Empty package, so importing a submodule skips the real __init__.py (DB, LDAP, ES clients)"""
    module = types.ModuleType(name)
    module.__path__ = [str(path)]
    return module


@pytest.fixture(params=["api_v01", "api_v02"])
def api(request, monkeypatch):
    """Test client for one API version, with the user rules index mocked"""
    version = request.param
    app = Flask("mozart")
    app.config.update(
        HYSDS_IOS_INDEX="hysds_ios-mozart", USER_RULES_INDEX="user_rules-mozart"
    )
    mozart_es = MagicMock()
    mozart_es.get_by_id.return_value = {"found": True}

    mozart = _package("mozart", PKG_DIR)
    mozart.app = app
    mozart.mozart_es = mozart_es
    stubs = {
        "mozart": mozart,
        "mozart.services": _package("mozart.services", PKG_DIR / "services"),
        f"mozart.services.{version}": _package(
            f"mozart.services.{version}", PKG_DIR / "services" / version
        ),
    }
    for name, module in stubs.items():
        monkeypatch.setitem(sys.modules, name, module)
    user_rules = importlib.import_module(f"mozart.services.{version}.user_rules")
    blueprint = Blueprint(version, __name__, url_prefix="/api")
    Api(blueprint).add_namespace(user_rules.user_rule_ns)
    app.register_blueprint(blueprint)
    yield app.test_client(), mozart_es

    # drop the modules bound to this test's app and mock, so the next test imports them again
    for name in [n for n in sys.modules if n.startswith(f"mozart.services.{version}.")]:
        del sys.modules[name]


def _updated_doc(mozart_es):
    return mozart_es.update_document.call_args.kwargs["body"]["doc"]


@pytest.mark.parametrize("priority", [0, 1, 9])
def test_update_saves_priority(api, priority):
    client, mozart_es = api
    res = client.put(URL, json={"id": RULE_ID, "priority": priority})
    assert res.status_code == 200, res.json
    assert _updated_doc(mozart_es)["priority"] == priority


def test_update_without_priority_keeps_it(api):
    client, mozart_es = api
    res = client.put(URL, json={"id": RULE_ID, "enabled": False})
    assert res.status_code == 200, res.json
    assert "priority" not in _updated_doc(mozart_es)
