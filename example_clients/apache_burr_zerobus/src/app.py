"""Run a Burr dice-roll application in a loop and send its spans to Zerobus Ingest.

Each run is one trace: a `run` root span, a span for each action (`roll_dice`,
`record_result`) and a `pick_number` span from the `__tracer` block in `roll_dice`.

Usage, from the example folder, in a shell where you loaded config.env:
    python src/app.py --runs 20 --interval 1
"""

import argparse
import logging
import random
import time

logging.basicConfig(level=logging.INFO, format="%(asctime)s %(name)s %(levelname)s %(message)s")

import zerobus_tracing  # noqa: E402  sets up the tracer provider and the exporter
from burr.core import ApplicationBuilder, State, action  # noqa: E402
from burr.integrations.opentelemetry import OpenTelemetryBridge  # noqa: E402
from burr.visibility import TracerFactory  # noqa: E402

log = logging.getLogger("app")


@action(reads=[], writes=["sides", "roll"])
def roll_dice(state: State, __tracer: TracerFactory) -> State:
    with __tracer("pick_number"):
        sides = 6
        roll = random.randint(1, sides)
        __tracer.log_attributes(sides=sides, roll=roll)
    return state.update(sides=sides, roll=roll)


@action(reads=["roll", "rolls"], writes=["rolls", "message"])
def record_result(state: State) -> State:
    return state.update(rolls=state["rolls"] + [state["roll"]], message=f"You rolled a {state['roll']}")


def build_app():
    return (
        ApplicationBuilder()
        .with_actions(roll_dice, record_result)
        .with_transitions(("roll_dice", "record_result"))
        .with_state(rolls=[])
        .with_entrypoint("roll_dice")
        .with_hooks(OpenTelemetryBridge())
        .build()
    )


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--runs", type=int, default=10, help="number of application runs")
    parser.add_argument("--interval", type=float, default=1.0, help="seconds between runs")
    args = parser.parse_args()

    try:
        for i in range(1, args.runs + 1):
            _, _, state = build_app().run(halt_after=["record_result"])
            log.info("run %d of %d: %s", i, args.runs, state["message"])
            time.sleep(args.interval)
    except KeyboardInterrupt:
        log.info("interrupted")
    finally:
        # Export the spans still in the batch before the process ends.
        zerobus_tracing.provider.shutdown()


if __name__ == "__main__":
    main()
