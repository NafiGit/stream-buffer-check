import contextlib
import io
import threading
import unittest

import stream_buffer_check as sbc


class ClassifyTests(unittest.TestCase):
    def test_streaming(self):
        self.assertEqual(sbc.classify([5, 60, 110, 160, 2000], 2010), "STREAMING")

    def test_single_late_chunk_is_buffered(self):
        self.assertEqual(sbc.classify([2000], 2005), "BUFFERED")

    def test_short_is_inconclusive(self):
        self.assertEqual(sbc.classify([5, 10], 20), "INCONCLUSIVE")
        self.assertEqual(sbc.classify([], 5000), "INCONCLUSIVE")

    def test_block_flushing_is_inconclusive(self):
        self.assertEqual(sbc.classify([900, 1000, 1100], 2000), "INCONCLUSIVE")


class ServerTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.srv = sbc.make_server(0)
        cls.base = f"http://127.0.0.1:{cls.srv.server_port}"
        threading.Thread(target=cls.srv.serve_forever, daemon=True).start()

    @classmethod
    def tearDownClass(cls):
        cls.srv.shutdown()
        cls.srv.server_close()

    def run_check(self, path):
        out, err = io.StringIO(), io.StringIO()
        with contextlib.redirect_stdout(out), contextlib.redirect_stderr(err):
            code = sbc.main(["check", self.base + path])
        return code, out.getvalue()

    def test_stream_detected(self):
        arrivals, total = sbc.measure(self.base + "/stream")
        self.assertGreater(len(arrivals), 20)
        self.assertEqual(sbc.classify(arrivals, total), "STREAMING")
        self.assertLess(arrivals[0], 500)

    def test_buffered_detected(self):
        arrivals, total = sbc.measure(self.base + "/buffered")
        self.assertEqual(sbc.classify(arrivals, total), "BUFFERED")
        self.assertGreater(arrivals[0], 0.8 * total)

    def test_cli_exit_codes(self):
        code, out = self.run_check("/stream")
        self.assertEqual(code, 0)
        self.assertIn("STREAMING", out)
        code, out = self.run_check("/buffered")
        self.assertEqual(code, 2)
        self.assertIn("BUFFERED", out)

    def test_errors_exit_1(self):
        self.assertEqual(self.run_check("/nope")[0], 1)  # 404
        with contextlib.redirect_stderr(io.StringIO()):
            self.assertEqual(sbc.main(["check", "http://127.0.0.1:1/"]), 1)  # refused

    def test_index_page(self):
        arrivals, _ = sbc.measure(self.base + "/")
        self.assertTrue(arrivals)


if __name__ == "__main__":
    unittest.main()
