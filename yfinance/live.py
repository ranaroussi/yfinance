import asyncio
import base64
import inspect
import json
from typing import List, Optional, Callable, Union

from websockets.sync.client import connect as sync_connect
from websockets.asyncio.client import connect as async_connect

from yfinance import utils
from yfinance.config import YfConfig
from yfinance.pricing_pb2 import PricingData
from google.protobuf.json_format import MessageToDict


_DEFAULT_URL = "wss://streamer.finance.yahoo.com/?version=2"


class BaseWebSocket:
    def __init__(self, url: str = _DEFAULT_URL, verbose=True):
        """
        Initialize the WebSocket client.

        Args:
            url (str): The WebSocket server URL. Defaults to Yahoo Finance's WebSocket URL.
            verbose (bool): Flag to enable or disable print statements. Defaults to True.
        """
        self.url = url
        self.verbose = verbose
        self.logger = utils.get_yf_logger()
        self._ws = None
        self._subscriptions = set()

    def _info(self, message):
        self.logger.info(message)
        if self.verbose:
            print(message)

    def _connection_failed(self, error):
        self.logger.error("Failed to connect to WebSocket: %s", error, exc_info=True)
        if self.verbose:
            print(f"Failed to connect to WebSocket: {error}")
        self._ws = None

    def _closed(self):
        self._ws = None
        self._info("WebSocket connection closed.")

    @staticmethod
    def _normalize_symbols(symbols):
        return [symbols] if isinstance(symbols, str) else symbols

    def _subscribe_message(self, symbols=()):
        self._subscriptions.update(symbols)
        return json.dumps({"subscribe": list(self._subscriptions)})

    def _unsubscribe_message(self, symbols):
        self._subscriptions.difference_update(symbols)
        return json.dumps({"unsubscribe": symbols})

    def _handle_stream_error(self, message, error):
        if not YfConfig.debug.hide_exceptions:
            raise
        self.logger.error(message, error, exc_info=True)
        if self.verbose:
            print(message, error)

    def _handle_handler_error(self, error):
        if not YfConfig.debug.hide_exceptions:
            raise
        self.logger.error("Error in message handler: %s", error, exc_info=True)
        if self.verbose:
            print("Error in message handler:", error)

    def _decode_message(self, base64_message: str) -> dict:
        try:
            decoded_bytes = base64.b64decode(base64_message)
            pricing_data = PricingData()
            pricing_data.ParseFromString(decoded_bytes)
            return MessageToDict(pricing_data, preserving_proto_field_name=True)
        except Exception as e:
            self._handle_stream_error("Failed to decode message: %s", e)
            return {
                'error': str(e),
                'raw_base64': base64_message
            }

    def _decode_raw_message(self, message):
        return self._decode_message(json.loads(message).get("message", ""))

    def _dispatch_message(self, decoded_message, message_handler):
        if not message_handler:
            print(decoded_message)
            return
        try:
            message_handler(decoded_message)
        except Exception as e:
            self._handle_handler_error(e)


class AsyncWebSocket(BaseWebSocket):
    """
    Asynchronous WebSocket client for streaming real time pricing data.
    """

    def __init__(self, url: str = _DEFAULT_URL, verbose=True):
        """
        Initialize the AsyncWebSocket client.

        Args:
            url (str): The WebSocket server URL. Defaults to Yahoo Finance's WebSocket URL.
            verbose (bool): Flag to enable or disable print statements. Defaults to True.
        """
        super().__init__(url, verbose)
        self._subscription_interval = 15  # seconds
        self._heartbeat_task = None

    async def _connect(self):
        try:
            if self._ws is None:
                self._ws = await async_connect(self.url)
                self._info("Connected to WebSocket.")
        except Exception as e:
            if YfConfig.debug.hide_exceptions:
                self._connection_failed(e)
            raise

    async def _periodic_subscribe(self):
        while True:
            try:
                await asyncio.sleep(self._subscription_interval)

                if self._subscriptions:
                    await self._ws.send(self._subscribe_message())

                    if self.verbose:
                        print(f"Heartbeat subscription sent for symbols: {self._subscriptions}")
            except Exception as e:
                if not YfConfig.debug.hide_exceptions:
                    raise
                self.logger.error("Error in heartbeat subscription: %s", e, exc_info=True)
                if self.verbose:
                    print(f"Error in heartbeat subscription: {e}")
                break

    async def subscribe(self, symbols: Union[str, List[str]]):
        """
        Subscribe to a stock symbol or a list of stock symbols.

        Args:
            symbols (Union[str, List[str]]): Stock symbol(s) to subscribe to.
        """
        await self._connect()

        symbols = self._normalize_symbols(symbols)
        await self._ws.send(self._subscribe_message(symbols))

        # Start heartbeat subscription task
        if self._heartbeat_task is None:
            self._heartbeat_task = asyncio.create_task(self._periodic_subscribe())

        self._info(f"Subscribed to symbols: {symbols}")

    async def unsubscribe(self, symbols: Union[str, List[str]]):
        """
        Unsubscribe from a stock symbol or a list of stock symbols.

        Args:
            symbols (Union[str, List[str]]): Stock symbol(s) to unsubscribe from.
        """
        await self._connect()

        symbols = self._normalize_symbols(symbols)
        await self._ws.send(self._unsubscribe_message(symbols))

        self._info(f"Unsubscribed from symbols: {symbols}")

    async def listen(self, message_handler=None):
        """
        Start listening to messages from the WebSocket server.

        Args:
            message_handler (Optional[Callable[[dict], None]]): Optional function to handle received messages.
        """
        await self._connect()
        self._info("Listening for messages...")

        while True:
            try:
                if self._ws is None:
                    # Connection was lost, open a new one and subscribe again
                    await self._connect()
                    await self._ws.send(self._subscribe_message())

                # The heartbeat stops on a failed send, e.g. after the connection dropped
                if self._heartbeat_task is None or self._heartbeat_task.done():
                    self._heartbeat_task = asyncio.create_task(self._periodic_subscribe())

                async for message in self._ws:
                    decoded_message = self._decode_raw_message(message)
                    if message_handler and inspect.iscoroutinefunction(message_handler):
                        try:
                            await message_handler(decoded_message)
                        except Exception as e:
                            self._handle_handler_error(e)
                    else:
                        self._dispatch_message(decoded_message, message_handler)

            except (KeyboardInterrupt, asyncio.CancelledError):
                self._info("WebSocket listening interrupted. Closing connection...")
                await self.close()
                break

            except Exception as e:
                self._handle_stream_error("Error while listening to messages: %s", e)

            # Attempt to reconnect if connection drops, or if server closed
            # it normally ('async for' then ends without an error)
            self._info("Attempting to reconnect...")
            await asyncio.sleep(3)  # backoff
            if self._ws is not None:
                await self._ws.close()
                self._ws = None

    async def close(self):
        """Close the WebSocket connection."""
        if self._heartbeat_task:
            self._heartbeat_task.cancel()
            self._heartbeat_task = None

        if self._ws is not None:
            await self._ws.close()
            self._closed()

    async def __aenter__(self):
        await self._connect()
        return self

    async def __aexit__(self, exc_type, exc_value, traceback):
        await self.close()


class WebSocket(BaseWebSocket):
    """
    Synchronous WebSocket client for streaming real time pricing data.
    """

    def _connect(self):
        try:
            if self._ws is None:
                self._ws = sync_connect(self.url)
                self._info("Connected to WebSocket.")
        except Exception as e:
            self._connection_failed(e)
            raise

    def subscribe(self, symbols: Union[str, List[str]]):
        """
        Subscribe to a stock symbol or a list of stock symbols.

        Args:
            symbols (Union[str, List[str]]): Stock symbol(s) to subscribe to.
        """
        self._connect()

        symbols = self._normalize_symbols(symbols)
        self._ws.send(self._subscribe_message(symbols))

        self._info(f"Subscribed to symbols: {symbols}")

    def unsubscribe(self, symbols: Union[str, List[str]]):
        """
        Unsubscribe from a stock symbol or a list of stock symbols.

        Args:
            symbols (Union[str, List[str]]): Stock symbol(s) to unsubscribe from.
        """
        self._connect()

        symbols = self._normalize_symbols(symbols)
        self._ws.send(self._unsubscribe_message(symbols))

        self._info(f"Unsubscribed from symbols: {symbols}")

    def listen(self, message_handler: Optional[Callable[[dict], None]] = None):
        """
        Start listening to messages from the WebSocket server.

        Args:
            message_handler (Optional[Callable[[dict], None]]): Optional function to handle received messages.
        """
        self._connect()
        self._info("Listening for messages...")

        while True:
            try:
                decoded_message = self._decode_raw_message(self._ws.recv())
                self._dispatch_message(decoded_message, message_handler)

            except KeyboardInterrupt:
                if self.verbose:
                    print("Received keyboard interrupt.")
                self.close()
                break

            except Exception as e:
                self._handle_stream_error("Error while listening to messages: %s", e)
                break

    def close(self):
        """Close the WebSocket connection."""
        if self._ws is not None:
            self._ws.close()
            self._closed()

    def __enter__(self):
        self._connect()
        return self

    def __exit__(self, exc_type, exc_value, traceback):
        self.close()
