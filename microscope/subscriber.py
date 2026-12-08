# Qt5 imports
from PyQt5 import QtCore

# Non-Qt imports
import zmq

from .dastardrecord import DastardRecord


class ZMQSubscriber(QtCore.QObject):
    """Code suggested by https://wiki.python.org/moin/PyQt/Writing%20a%20client%20for%20a%20zeromq%20service"""

    pulserecord = QtCore.pyqtSignal(DastardRecord)

    def __init__(self, host: str, port: str | int) -> None:
        QtCore.QObject.__init__(self)

        # Socket to talk to server
        context = zmq.Context()
        self.socket = context.socket(zmq.SUB)

        self.host = host
        self.baseport = port
        self.address = f"tcp://{self.host}:{self.baseport}"
        self.socket.connect(self.address)
        # DASTARD's messages hold every channel, so take them all and keep the records of `channels`.
        self.socket.setsockopt(zmq.SUBSCRIBE, b"")
        self.channels: frozenset[int] = frozenset()
        print(f"Collecting updates from dastard at {self.address}")

        self.quit_once = False
        self.running = False

    def subscribe(self, chanindex: int) -> None:
        self.channels |= {chanindex}

    def unsubscribe(self, chanindex: int) -> None:
        self.channels -= {chanindex}

    def data_monitor_loop(self) -> None:
        if self.quit_once:
            raise ValueError("Cannot run a ZMQListener.loop more than once!")
        self.running = True
        while self.running:
            # Check socket for events, with 100 ms timeout (so this loop and
            # its thread can end quickly when self.running set to False)
            if self.socket.poll(100) == 0:
                continue

            stream = self.socket.recv()
            try:
                records = DastardRecord.fromArrow(stream, self.channels)
            except Exception as e:
                print(f"Error processing pulse records is: {e}")
                return

            for record in records:
                self.pulserecord.emit(record)

        self.socket.close()
        self.quit_once = True
        print("ZMQListener quit cleanly")
