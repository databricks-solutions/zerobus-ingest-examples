"""A text-only Pipecat bot that sends its OpenTelemetry traces to Zerobus Ingest.

The bot hosts a dice game. Each user message asks the LLM for a roll. With tracing on,
Pipecat records a `conversation` span for the run, a `turn` span for each user message
and an `llm` span for each model call. The OTLP/HTTP exporter sends the spans to the
Zerobus Ingest OTLP endpoint, which writes them to a Delta table.

Usage (from the example folder, with the variables from config.env loaded):
    python src/bot.py --turns 5
"""

# Tracing setup: the token class on a requests.Session, the session on the
# OTLP/HTTP exporter, and the exporter on Pipecat's setup_tracing().
import os

import requests
from opentelemetry import trace
from opentelemetry.exporter.otlp.proto.http.trace_exporter import OTLPSpanExporter
from pipecat.utils.tracing.setup import setup_tracing

from zerobus_auth import ZerobusTokenAuth

TABLE = os.environ["ZEROBUS_TABLE"]

session = requests.Session()
session.auth = ZerobusTokenAuth(
    workspace_url=os.environ["DATABRICKS_WORKSPACE_URL"],
    workspace_id=os.environ["ZEROBUS_WORKSPACE_ID"],
    client_id=os.environ["DATABRICKS_CLIENT_ID"],
    client_secret=os.environ["DATABRICKS_CLIENT_SECRET"],
    table=TABLE,
    cache_seconds=int(os.environ.get("TOKEN_CACHE_SECONDS", "3000")),
)
exporter = OTLPSpanExporter(
    endpoint=os.environ["ZEROBUS_SERVER_ENDPOINT"].rstrip("/") + "/v1/traces",
    headers={"x-databricks-zerobus-table-name": TABLE},
    session=session,
)
setup_tracing(service_name=os.environ.get("OTEL_SERVICE_NAME", "pipecat-zerobus"), exporter=exporter)

# The bot: a text-only pipeline, built after tracing is set up.
import argparse  # noqa: E402
import asyncio  # noqa: E402
import sys  # noqa: E402

from pipecat.frames.frames import (  # noqa: E402
    EndFrame,
    LLMFullResponseEndFrame,
    LLMMessagesAppendFrame,
    LLMTextFrame,
    UserStartedSpeakingFrame,
    UserStoppedSpeakingFrame,
)
from pipecat.pipeline.pipeline import Pipeline  # noqa: E402
from pipecat.pipeline.worker import PipelineWorker  # noqa: E402
from pipecat.processors.aggregators.llm_context import LLMContext  # noqa: E402
from pipecat.processors.aggregators.llm_response_universal import LLMContextAggregatorPair  # noqa: E402
from pipecat.processors.frame_processor import FrameProcessor  # noqa: E402
from pipecat.services.openai.llm import OpenAILLMService  # noqa: E402
from pipecat.workers.runner import WorkerRunner  # noqa: E402

from text_bot_output import TextBotOutput  # noqa: E402

SYSTEM_INSTRUCTION = (
    "You host a dice game. When the user asks for a roll, pick a whole number from 1 to 6 "
    "and answer in one short sentence, for example: You rolled a 4."
)
USER_MESSAGES = ["Roll a die for me.", "Roll again, please.", "One more roll.", "Roll the die."]
REPLY_TIMEOUT_SECONDS = 60


class ReplyPrinter(FrameProcessor):
    """Prints each bot reply and tells the conversation driver that the reply is complete."""

    def __init__(self):
        super().__init__()
        self.replied = asyncio.Event()
        self._parts = []

    async def process_frame(self, frame, direction):
        await super().process_frame(frame, direction)
        if isinstance(frame, LLMTextFrame):
            self._parts.append(frame.text)
        elif isinstance(frame, LLMFullResponseEndFrame):
            print("bot:", "".join(self._parts).strip(), flush=True)
            self._parts.clear()
            self.replied.set()
        await self.push_frame(frame, direction)


async def converse(worker, printer, turns, pause_seconds):
    """Sends one user message per turn, waits for each reply, then ends the conversation."""
    try:
        for number in range(turns):
            user_text = USER_MESSAGES[number % len(USER_MESSAGES)]
            print(f"user: {user_text}", flush=True)
            printer.replied.clear()
            await worker.queue_frames([
                UserStartedSpeakingFrame(),
                LLMMessagesAppendFrame([{"role": "user", "content": user_text}], run_llm=True),
                UserStoppedSpeakingFrame(),
            ])
            await asyncio.wait_for(printer.replied.wait(), timeout=REPLY_TIMEOUT_SECONDS)
            await asyncio.sleep(pause_seconds)
    except TimeoutError:
        print(
            f"No reply from the LLM within {REPLY_TIMEOUT_SECONDS} seconds. "
            "Check LLM_BASE_URL, LLM_API_KEY and LLM_MODEL.",
            file=sys.stderr,
            flush=True,
        )
    finally:
        await worker.queue_frame(EndFrame())


async def main():
    parser = argparse.ArgumentParser(description="Text-only Pipecat bot with traces to Zerobus Ingest.")
    parser.add_argument("--turns", type=int, default=5, help="number of user messages (default 5)")
    parser.add_argument("--pause", type=float, default=1.0, help="seconds between turns (default 1)")
    parser.add_argument("--conversation-id", default=None, help="conversation.id value (default: a UUID)")
    args = parser.parse_args()

    llm = OpenAILLMService(
        api_key=os.environ["LLM_API_KEY"],
        base_url=os.environ.get("LLM_BASE_URL") or None,
        settings=OpenAILLMService.Settings(
            model=os.environ["LLM_MODEL"],
            system_instruction=SYSTEM_INSTRUCTION,
        ),
    )
    aggregators = LLMContextAggregatorPair(LLMContext())
    printer = ReplyPrinter()
    pipeline = Pipeline([aggregators.user(), llm, TextBotOutput(), printer, aggregators.assistant()])

    worker = PipelineWorker(pipeline, enable_tracing=True, conversation_id=args.conversation_id)
    runner = WorkerRunner(handle_sigint=True, handle_sigterm=True)
    driver = []

    @worker.event_handler("on_pipeline_started")
    async def on_pipeline_started(worker, frame):
        driver.append(asyncio.create_task(converse(worker, printer, args.turns, args.pause)))

    await runner.add_workers(worker)
    await runner.run()
    # Export the spans still in the batch before the process exits.
    trace.get_tracer_provider().shutdown()


if __name__ == "__main__":
    asyncio.run(main())
