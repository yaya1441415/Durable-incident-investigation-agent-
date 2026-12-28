import time, json
from engine_project.runs import fetch_run, insert_step, complete_step, fail_step, finish_run, add_usage
from engine_project.agent.models import Message, Role, StepType, RunStatus
from engine_project.agent.tools import ToolRegistry


async def run_agent(conn, run_id, llm, registry) -> None:
    run = await fetch_run(conn, run_id)
    
    seq = 0
    messages = [
        Message(role=Role.SYSTEM, text=run["system_prompt"]),
        Message(role=Role.USER, text=run["task"])
    ]

    for turn in range(run["max_steps"]):
        seq+=1
        step_id = await insert_step(
            conn, run["id"], seq, StepType.LLM_CALL, 
            {"message_count": len(messages)}
        )
        t0 = time.perf_counter() #start timer
        try:
            resp = await llm.complete(messages, registry.definitions())
        except Exception as exc:
            # The model call itself broke (network, rate limit, bad reply).
            # Close the step and the run, so neither is left hanging.
            error = f"{type(exc).__name__}: {getattr(exc, 'body', None) or exc}"
            await fail_step(conn, step_id, "TRANSIENT", error)
            await finish_run(conn, run["id"], RunStatus.FAILED,
                             failure_reason=f"LLM call failed: {error}")
            return
        latency_ms = int((time.perf_counter() - t0) * 1000)

        prompt_tokens=resp.prompt_tokens
        completion_tokens=resp.completion_tokens
        output = {
                    "content": resp.content,
                    "tool_calls": [c.model_dump() for c in resp.tool_calls]
                }

        await complete_step(conn, step_id, output,prompt_tokens, completion_tokens ,latency_ms=latency_ms)
        messages.append(Message(role=Role.ASSISTANT, text=resp.content, tool_calls=resp.tool_calls))
        await add_usage(conn, run_id, resp.prompt_tokens + resp.completion_tokens)

        if len(resp.tool_calls) == 0:
            messages.append(Message(role=Role.USER, text="Call submit_diagnosis when you have found the root cause."))
            continue

    
        for call in resp.tool_calls:
            seq+=1
            step_id = await insert_step(
                conn, run["id"], seq, StepType.TOOL_CALL,
                {"provider_id": call.provider_id,
                "tool_name": call.tool_name,
                "argument": call.argument},
            )

            result = await registry.run(call)

            if result.ok:
                await complete_step(conn, step_id, result.model_dump())
            else:
                await fail_step(conn, step_id, result.error_type, result.error_message)

            # the model must see the result (or the error) of every call it made
            messages.append(Message(
                role=Role.TOOL,
                text=result.output if result.ok else result.error_message,
                tool_call_id=call.provider_id,
            ))

            if call.tool_name == "submit_diagnosis" and result.ok:
                seq+=1
                final_id = await insert_step(conn, run["id"], seq, StepType.FINAL, {})
                await complete_step(conn, final_id, json.loads(result.output))
                await finish_run(conn, run["id"], RunStatus.COMPLETED, result=result.output)
                return 

    await finish_run(conn, run["id"], RunStatus.FAILED, failure_reason="max_steps reached")

    return 


        


        