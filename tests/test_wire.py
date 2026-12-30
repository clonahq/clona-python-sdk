"""Tests of how an answer of the API is read, with no server."""

from __future__ import annotations

import sys
import unittest
from pathlib import Path

SDK_SRC = Path(__file__).resolve().parents[1] / "src"
if str(SDK_SRC) not in sys.path:
    sys.path.insert(0, str(SDK_SRC))

from clona import TransportError  # noqa: E402
from clona._operations import health, mcp, snapshots  # noqa: E402
from clona._wire import AnswerForm, Response  # noqa: E402


class ResponseTests(unittest.TestCase):
    def test_malformed_answer(self) -> None:
        """An answer that is not the API's own, such as a proxy's page, raises ``TransportError`` with the HTTP status."""
        no_json = "invalid JSON response (HTTP 200)"
        for status_code, content, form, message, said_status in (
            (200, b"<html>", AnswerForm.DATA, no_json, 200),
            (200, b"\xff", AnswerForm.DATA, no_json, 200),
            (200, b"<html>", AnswerForm.JSON, no_json, 200),
            (502, b"<html>", AnswerForm.DATA, "HTTP 502 with non-JSON error body", 502),
            (502, b"\xff", AnswerForm.BYTES, "HTTP 502 with non-JSON error body", 502),
            (500, b"{}", AnswerForm.DATA, "HTTP 500 error without Clona error envelope", 500),
            (500, b"[]", AnswerForm.JSON, "HTTP 500 error without Clona error envelope", 500),
            (200, b"[]", AnswerForm.DATA, "expected JSON envelope object", None),
            (200, b'{"version": true, "status": "ok", "data": {}}', AnswerForm.DATA, "malformed Clona envelope header", None),
            (200, b'{"version": 1, "data": {}}', AnswerForm.DATA, "malformed Clona envelope header", None),
            (200, b'{"version": 1, "status": "ok"}', AnswerForm.DATA, "envelope status=ok missing data object", None),
        ):
            with self.subTest(status_code=status_code, content=content, form=form), self.assertRaises(TransportError) as raised:
                Response(status_code, content).read(form)

            self.assertEqual((str(raised.exception), raised.exception.status_code), (message, said_status))

    def test_no_object(self) -> None:
        """The two answers with no envelope are JSON objects."""
        for operation in (health.healthz(), mcp.mcp_request("tools/list", None, request_id=1)):
            with self.subTest(operation.request.path), self.assertRaisesRegex(TransportError, "unexpected non-object"):
                operation.read(Response(200, b"[]").read(operation.form))

    def test_no_list(self) -> None:
        """An answer without the list of objects that was asked for is an error, and no empty list."""
        for data in ({}, {"snapshots": None}, {"snapshots": {}}, {"snapshots": ["snp_1"]}):
            with self.subTest(data=data), self.assertRaisesRegex(TransportError, "list field: snapshots"):
                snapshots.list_snapshots(limit=None, arch=None).read(data)

        for result in (None, {}, {"tools": None}, {"tools": ["exec"]}):
            with self.subTest(result=result), self.assertRaisesRegex(TransportError, "tools"):
                mcp.read_tools({"result": result})


if __name__ == "__main__":
    unittest.main()
