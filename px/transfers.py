"""Drive macOS upstream transfers from the asyncio loop."""

import asyncio
import threading
from concurrent.futures import ThreadPoolExecutor

import mcurl
from mcurl import libcurl

from .debug import dprint


class ThreadedTransfers:
    """Original upstream driver for platforms outside the macOS trial."""

    def __init__(self, multi):
        self.multi = multi

    async def do(self, curl):
        return await asyncio.to_thread(self.multi.do, curl)

    async def remove(self, curl):
        await asyncio.to_thread(self.multi.remove, curl)

    async def stop(self, curl):
        await asyncio.to_thread(self.multi.stop, curl)

    def close(self):
        pass


class MacTransfers:
    def __init__(self, multi, loop, threads):
        self.multi = multi
        self.loop = loop
        self.easy_pool = ThreadPoolExecutor(max_workers=threads, thread_name_prefix="px-easy")
        self.pending = {}
        self.readers = set()
        self.writers = set()
        self.timer = None
        self.closed = False
        self.socket_cb = mcurl.ffi.callback(mcurl.ffi.typeof(libcurl.socket_callback), self._socket_changed)
        self.timer_cb = mcurl.ffi.callback(mcurl.ffi.typeof(libcurl.multi_timer_callback), self._timer_changed)
        libcurl.curl_multi_setopt(multi._multi, libcurl.CURLMOPT_SOCKETFUNCTION, self.socket_cb)
        libcurl.curl_multi_setopt(multi._multi, libcurl.CURLMOPT_TIMERFUNCTION, self.timer_cb)
        loop.add_reader(multi._wake_r, self._resume)

    def _socket_changed(self, _easy, fd, interest, _user, _socket):
        try:
            if interest in (libcurl.CURL_POLL_IN, libcurl.CURL_POLL_INOUT):
                if fd not in self.readers:
                    self.loop.add_reader(fd, self._drive, fd, libcurl.CURL_CSELECT_IN)
                    self.readers.add(fd)
            elif fd in self.readers:
                self.loop.remove_reader(fd)
                self.readers.remove(fd)
            if interest in (libcurl.CURL_POLL_OUT, libcurl.CURL_POLL_INOUT):
                if fd not in self.writers:
                    self.loop.add_writer(fd, self._drive, fd, libcurl.CURL_CSELECT_OUT)
                    self.writers.add(fd)
            elif fd in self.writers:
                self.loop.remove_writer(fd)
                self.writers.remove(fd)
        except Exception as exc:
            self.loop.call_soon(self._fail_pending, exc)
            return -1
        return 0

    def _timer_changed(self, _multi, timeout_ms, _user):
        if self.timer is not None:
            self.timer.cancel()
            self.timer = None
        if timeout_ms >= 0:
            self.timer = self.loop.call_later(timeout_ms / 1000, self._drive, libcurl.CURL_SOCKET_TIMEOUT, 0)
        return 0

    def _fail_pending(self, exc):
        for future in self.pending.values():
            if not future.done():
                future.set_exception(exc)

    def _drive(self, fd, mask):
        if self.closed:
            return
        try:
            # Standalone easy handles (including PAC fetches) briefly use this
            # lock to register their callbacks, never for their network wait.
            with self.multi._lock:
                count = mcurl.ffi.new("int *")
                result = libcurl.curl_multi_socket_action(self.multi._multi, fd, mask, count)
                if result not in (libcurl.CURLM_OK, libcurl.CURLM_BAD_SOCKET):
                    self._fail_pending(RuntimeError(self.multi.strerror(result)))
                    return
                # Px's response writer accepts a full chunk or fails. Each DONE message can wake its own waiter.
                while (msg := libcurl.curl_multi_info_read(self.multi._multi, count)) != mcurl.ffi.NULL:
                    if msg.msg == libcurl.CURLMSG_DONE:
                        curl = self.multi.handles[mcurl.gethash(msg.easy_handle)]
                        self.multi._finish(curl, msg.data.result)
                        future = self.pending[curl]
                        if not future.done():
                            future.set_result(None)
        except Exception as exc:
            self._fail_pending(exc)

    def _resume(self):
        try:
            self.multi._drain_wake()
            with self.multi._lock:
                resumed = self.multi._apply_pending_resumes()
            if resumed:
                self._drive(libcurl.CURL_SOCKET_TIMEOUT, 0)
        except Exception as exc:
            self._fail_pending(exc)

    async def remove(self, curl):
        self.multi.remove(curl)

    async def stop(self, curl):
        if curl.easyhash in self.multi.handles:
            self.multi.stop(curl)
        curl.close()  # Release any proxy-auth retry slot.

    def close(self):
        self.closed = True
        libcurl.curl_multi_setopt(self.multi._multi, libcurl.CURLMOPT_SOCKETFUNCTION, libcurl.socket_callback)
        libcurl.curl_multi_setopt(self.multi._multi, libcurl.CURLMOPT_TIMERFUNCTION, libcurl.multi_timer_callback)
        self.loop.remove_reader(self.multi._wake_r)
        for fd in self.readers:
            self.loop.remove_reader(fd)
        for fd in self.writers:
            self.loop.remove_writer(fd)
        if self.timer is not None:
            self.timer.cancel()
        for future in self.pending.values():
            future.cancel()
        self.easy_pool.shutdown(wait=False, cancel_futures=True)

    async def _easy(self, curl):
        # Connection-bound easy transfers may synchronously read an upload.
        # Keep them out of both the event loop and the DNS/PAC executor.
        aborted = threading.Event()
        curl.set_xferinfo(lambda *_: int(aborted.is_set()))
        work = self.easy_pool.submit(self.multi.do, curl)
        job = asyncio.wrap_future(work, loop=self.loop)
        try:
            return await asyncio.shield(job)
        except asyncio.CancelledError:
            if work.cancel():
                raise
            aborted.set()
            # The caller may free CURLOPT_RESOLVE or reset this easy handle.
            # Wait until libcurl has actually returned before releasing either.
            while not job.done():
                try:
                    await asyncio.shield(job)
                except asyncio.CancelledError:
                    continue
                except Exception:
                    break
            if not job.cancelled():
                job.exception()
            raise

    async def do(self, curl):
        if curl.is_easy:
            return await self._easy(curl)
        while True:
            self.multi._watch_negotiate(curl)
            future = self.loop.create_future()
            self.pending[curl] = future
            try:
                self.multi.add(curl)
                await future
            except BaseException:
                await self.stop(curl)
                raise
            finally:
                del self.pending[curl]
            curl._save_auth()
            self._set_error(curl)
            if curl.proxy is None or not self._retry_or_finish(curl):
                break

        if curl.is_connect and curl.sock_fd is None:
            ret, sock_fd = curl.get_activesocket()
            if ret == libcurl.CURLE_OK:
                curl.sock_fd = sock_fd
            else:
                curl.errstr += f"Failed to get active socket: {ret}, {sock_fd}; "
                curl.resp = 503
        return len(curl.errstr) == 0

    def _retry_or_finish(self, curl):
        """Apply pymcurl 8.23.0.4 completion semantics to a transfer driven by asyncio."""
        # Adapted from pymcurl MCurl.do(), copyright (c) 2024-2026 Ganesh Viswanathan (MIT).
        auth_failed = None
        code = self._proxy_response(curl)
        if code == 407:
            if curl.suppress:
                curl.resp = 502
                curl.errstr += "Truncated proxy response; "
            elif curl.auth is None:
                if not curl.is_connect:
                    curl.resp = code
            elif self.multi._negotiate_local_failure(curl):
                curl.resp = 401
                curl.errstr = mcurl.NEGOTIATE_NO_CREDENTIALS
            elif not curl._ntlm_reconnect_retried and self.multi._ntlm_resumed(curl):
                if self._retry_ntlm(curl):
                    return True
            else:
                reason = (
                    "single sign-on failed, user/password might be required"
                    if curl.user is None
                    else "check user/password or try different auth method"
                )
                curl.resp = 401
                curl.errstr += f"Proxy authentication failed: {reason}; "
                auth_failed = True
        elif code and curl.cerr == libcurl.CURLE_OK:
            auth_failed = False

        if curl._ntlm_reconnect_retried:
            libcurl.curl_easy_setopt(curl.easy, libcurl.CURLOPT_FRESH_CONNECT, mcurl.py2cbool(False))
            libcurl.curl_easy_setopt(curl.easy, libcurl.CURLOPT_FORBID_REUSE, mcurl.py2cbool(False))
        self.multi._record_proxy_auth(curl, auth_failed)
        return False

    @staticmethod
    def _proxy_response(curl):
        if curl._stopped:
            return None
        if curl.cerr == libcurl.CURLE_OK:
            ret, status = curl.get_response()
        elif curl.cerr == libcurl.CURLE_COULDNT_CONNECT:
            # Only a definitive CONNECT 407 counts. libcurl can retain an intermediate 407 after a socket error.
            message = curl.get_errorbuffer()
            if mcurl.TUNNEL_407 not in message and not message.startswith(mcurl.SSPI_AUTH_FAILURES):
                return None
            ret, status = curl.get_connect_response()
        else:
            return None
        return status if ret == libcurl.CURLE_OK else None

    def _retry_ntlm(self, curl):
        if curl._content_length and curl._seek(0, 0) != libcurl.CURL_SEEKFUNC_OK:
            curl.resp = 503
            curl.errstr += "Request body cannot be resent after NTLM reconnect; "
            return False

        dprint(curl.easyhash + ": NTLM resumed after reconnect, retrying on a fresh connection")
        curl._ntlm_reconnect_retried = True
        libcurl.curl_easy_setopt(curl.easy, libcurl.CURLOPT_FRESH_CONNECT, mcurl.py2cbool(True))
        libcurl.curl_easy_setopt(curl.easy, libcurl.CURLOPT_FORBID_REUSE, mcurl.py2cbool(True))
        with self.multi._lock:
            self.multi._remove_handle(curl)
        curl.cerr = libcurl.CURLE_OK
        curl.resp = 503
        curl.errstr = ""
        curl.suppress = False
        curl.sentheaders = False
        curl.done = False
        return True

    def _set_error(self, curl):
        if curl.cerr == libcurl.CURLE_OK:
            return
        if curl.cerr == libcurl.CURLE_SEND_FAIL_REWIND:
            curl.resp = 503
            curl.errstr += mcurl.REWIND_ERROR
        elif curl.cerr == libcurl.CURLE_AUTH_ERROR and self.multi._negotiate_local_failure(curl):
            curl.resp = 401
            curl.errstr = mcurl.NEGOTIATE_NO_CREDENTIALS
        elif curl.cerr in _HTTP_ERRORS:
            curl.resp = _HTTP_ERRORS[curl.cerr]
            curl.errstr += mcurl.Curl.strerror(curl.cerr)
        else:
            curl.resp = 503
            curl.errstr += f"Curl error {curl.cerr}"


_HTTP_ERRORS = {
    libcurl.CURLE_URL_MALFORMAT: 400,
    libcurl.CURLE_AUTH_ERROR: 407,
    libcurl.CURLE_UNSUPPORTED_PROTOCOL: 501,
    libcurl.CURLE_NOT_BUILT_IN: 501,
    libcurl.CURLE_COULDNT_RESOLVE_PROXY: 502,
    libcurl.CURLE_COULDNT_RESOLVE_HOST: 502,
    libcurl.CURLE_COULDNT_CONNECT: 502,
    libcurl.CURLE_SSL_CONNECT_ERROR: 502,
    libcurl.CURLE_PEER_FAILED_VERIFICATION: 502,
    libcurl.CURLE_SSL_CERTPROBLEM: 502,
    libcurl.CURLE_SSL_CACERT_BADFILE: 502,
    libcurl.CURLE_SEND_ERROR: 502,
    libcurl.CURLE_RECV_ERROR: 502,
    libcurl.CURLE_GOT_NOTHING: 502,
    libcurl.CURLE_HTTP2: 502,
    libcurl.CURLE_OPERATION_TIMEDOUT: 504,
}
