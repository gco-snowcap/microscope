"""The ZMQ messages DASTARD publishes on its records port (see doc/BINARY_FORMATS.md in DASTARD): one frame, an
Arrow IPC stream of records as one record batch. DASTARD puts every channel of a data block in one message; these
demos send one record per message."""

import time

import numpy as np
import pyarrow as pa


class DastardPulse:
    """Make the records port messages of one DASTARD channel"""

    def __init__(self, channelIndex, presamples, sampletime, voltsperarb):
        self.__dict__.update(locals())
        self.frame = 0

    def message(self, data, trig_time=None):
        """The ZMQ message (one frame, an Arrow IPC stream) of one record, `data` (uint16 or, for signed data, int16 samples)."""
        if data.dtype.type not in {np.uint16, np.int16}:
            raise ValueError(f"DASTARD records hold uint16 or int16 samples, not {data.dtype}")
        if trig_time is None:
            trig_time = time.time_ns()
        batch = pa.record_batch({
            "channel_index": pa.array([self.channelIndex], pa.uint16()),
            "trig_time": pa.array([trig_time], pa.timestamp("ns", tz="UTC")),
            "trig_frame": pa.array([self.frame], pa.int64()),
            "presamples": pa.array([self.presamples], pa.uint32()),
            "sample_period": pa.array([self.sampletime], pa.float32()),
            "volts_per_arb": pa.array([self.voltsperarb], pa.float32()),
            "pulse": pa.array([data], pa.list_(pa.from_numpy_dtype(data.dtype))),
        })
        self.frame += len(data)
        sink = pa.BufferOutputStream()
        with pa.ipc.new_stream(sink, batch.schema) as writer:
            writer.write_batch(batch)
        return sink.getvalue().to_pybytes()
