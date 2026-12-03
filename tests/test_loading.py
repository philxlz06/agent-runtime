import pytest
from agent_runtime.workflow import REGISTRY
from agent_runtime.worker import load_workflow_modules


def test_loading_a_module_registers_its_workflows():
    load_workflow_modules("sample_workflows")
    assert "sample_only_here" in REGISTRY


def test_unknown_module_fails_loudly():
    with pytest.raises(ModuleNotFoundError):
        load_workflow_modules("does_not_exist")
