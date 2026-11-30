from utils import fastjson


class LogInput:
    def __init__(self, kafka_value):
        try:
            # fastjson.loads handles both bytes (straight off Kafka) and str.
            try:
                data = fastjson.loads(kafka_value)
            except ValueError:
                # A stray non-UTF-8 byte inside the log text (scanners put
                # 0xFF in a Referer) makes orjson reject the WHOLE envelope.
                # Retry with that byte as U+FFFD so the line still parses.
                if not isinstance(kafka_value, (bytes, bytearray)):
                    raise
                data = fastjson.loads(kafka_value.decode("utf-8", "replace"))
            self.meta = data.get("meta", {})
            raw = data.get("raw", "")
            self.raw = raw.strip() if isinstance(raw, str) else str(raw).strip()
            self.program = self.meta.get("source_program", "unknown")
            self.valid = True
        except Exception:
            self.valid = False
            try:
                if isinstance(kafka_value, (bytes, bytearray)):
                    self.raw = kafka_value.decode("utf-8", "ignore")
                else:
                    self.raw = str(kafka_value)
            except Exception:
                self.raw = ""
            self.program = "unknown"
            self.meta = {}
