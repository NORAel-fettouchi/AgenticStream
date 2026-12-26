"""PyFlink UDFs and type tags for USGS event-time windows."""

from pyflink.common import Types
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.datastream.functions import ProcessWindowFunction, ReduceFunction
from pyflink.datastream.output_tag import OutputTag

from streaming.usgs_event_windows import format_window_count

USGS_OBSERVATION_TYPE = Types.TUPLE(
    [
        Types.STRING(),
        Types.LONG(),
        Types.STRING(),
        Types.STRING(),
        Types.LONG(),
    ]
)
# Keep the tag type information separate from the stream type; PyFlink caches
# Java type handles on stream TypeInformation objects.
LATE_USGS_EVENTS = OutputTag(
    "late_usgs_events",
    Types.TUPLE(
        [
            Types.STRING(),
            Types.LONG(),
            Types.STRING(),
            Types.STRING(),
            Types.LONG(),
        ]
    ),
)


class UsgsObservationTimestampAssigner(TimestampAssigner):
    """Extract event time from the typed USGS observation tuple."""

    def extract_timestamp(
        self,
        value: tuple[str, int, str, str, int],
        record_timestamp: int,
    ) -> int:
        return value[1]


class UsgsEventCountReducer(ReduceFunction):
    """Increment a per-window count while retaining one event for late output."""

    def reduce(
        self,
        first: tuple[str, int, str, str, int],
        second: tuple[str, int, str, str, int],
    ) -> tuple[str, int, str, str, int]:
        return first[0], first[1], first[2], first[3], first[4] + second[4]


class UsgsZoneWindowAggregator(ProcessWindowFunction):
    """Count USGS events for one geographic cell and event-time window."""

    def process(self, key, context, elements):
        aggregate = next(iter(elements))
        window = context.window()
        yield format_window_count(
            key,
            window.start,
            window.end,
            aggregate[4],
        )
