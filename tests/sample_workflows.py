from agent_runtime.workflow import workflow

@workflow
async def sample_only_here():
    return "ok"
