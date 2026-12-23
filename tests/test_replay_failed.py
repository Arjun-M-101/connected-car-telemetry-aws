"""Replay of failed readings: the stored record has the format AWS documents for an S3 on-failure destination, and
the replay runs the real state Lambda code from template.yaml."""
import base64, io, json, pathlib, sys

sys.path.insert(0, str(pathlib.Path(__file__).resolve().parents[1] / "scripts"))
import replay_failed as rf
from test_state_processor import event, lam, reading  # noqa: F401  (lam is a fixture)


class FakeS3:
    def __init__(self, objects):
        self.objects = dict(objects)

    def get_paginator(self, _):
        class Pages:
            def paginate(_, Bucket, Prefix):
                return [{"Contents": [{"Key": k} for k in sorted(self.objects) if k.startswith(Prefix)]}]
        return Pages()

    def get_object(self, Bucket, Key):
        return {"Body": io.BytesIO(self.objects[Key].encode())}

    def delete_object(self, Bucket, Key):
        del self.objects[Key]


class FakeLambda:
    def __init__(self, answer):
        self.answer, self.events = answer, []

    def invoke(self, FunctionName, Payload):
        self.events.append(json.loads(Payload))
        answer = self.answer(self.events[-1]) if callable(self.answer) else self.answer
        return {"Payload": io.BytesIO(json.dumps(answer).encode())}


class FakeSqs:
    def __init__(self, keys):
        self.messages = {str(i): json.dumps({"detail": {"object": {"key": k}}}) for i, k in enumerate(keys)}

    def get_queue_url(self, QueueName):
        return {"QueueUrl": "q"}

    def receive_message(self, **_):
        return {"Messages": [{"Body": b, "ReceiptHandle": h} for h, b in self.messages.items()]}

    def delete_message(self, QueueUrl, ReceiptHandle):
        del self.messages[ReceiptHandle]


def stored(*readings):
    event = {"Records": [{"kinesis": {"data": base64.b64encode(json.dumps(r).encode()).decode(), "sequenceNumber": str(i)}}
                         for i, r in enumerate(readings)]}
    return json.dumps({"requestContext": {"condition": "RetryAttemptsExhausted"}, "version": "1.0",
                       "KinesisBatchInfo": {"batchSize": len(readings)}, "payload": json.dumps(event)})


KEY = "aws/lambda/6d3f/shardId-000000000000/2026/12/23/2026-12-23T10.00.00-ab"
READING = {"vehicle_id": "CAR-001", "event_time": "2026-10-14T10:00:00+00:00", "speed_kmph": 40}


def test_accepted_batch_is_replayed_and_removed_with_its_queue_message():
    s3, lam = FakeS3({KEY: stored(READING), "telemetry/x.parquet": ""}), FakeLambda({"batchItemFailures": []})
    keys = rf.failed_batches(s3, "b")
    assert keys == [KEY]                                       # normal data is never touched
    assert rf.replay(s3, lam, "b", keys) == ([KEY], [])
    assert json.loads(base64.b64decode(lam.events[0]["Records"][0]["kinesis"]["data"])) == READING
    assert list(s3.objects) == ["telemetry/x.parquet"]
    sqs = FakeSqs([KEY, "aws/lambda/other"])
    assert rf.clear_queue(sqs, [KEY]) == 1 and len(sqs.messages) == 1


def test_batch_that_still_fails_is_kept():
    for answer in ({"batchItemFailures": [{"itemIdentifier": "0"}]}, {"errorMessage": "crash"}, None):
        s3 = FakeS3({KEY: stored(READING)})
        assert rf.replay(s3, FakeLambda(answer), "b", [KEY]) == ([], [KEY])
        assert KEY in s3.objects


def test_failed_write_is_replayed_through_the_real_state_lambda(lam):
    batch = event(reading(0, speed_kmph=42.0))
    lam.ddb.fail_next = 1
    assert lam.handler(batch, None)["batchItemFailures"]       # Lambda would now store this batch in S3
    s3 = FakeS3({KEY: json.dumps({"payload": json.dumps(batch)})})
    real = FakeLambda(lambda stored_event: lam.handler(stored_event, None))
    assert rf.replay(s3, real, "b", [KEY]) == ([KEY], [])
    assert lam.ddb.items["CAR-001"]["speed_kmph"] == 42.0


def test_late_replay_does_not_overwrite_newer_state(lam):
    old = {"payload": json.dumps(event(reading(0, speed_kmph=42.0)))}
    lam.handler(event(reading(30, speed_kmph=80.0)), None)
    real = FakeLambda(lambda stored_event: lam.handler(stored_event, None))
    assert rf.replay(FakeS3({KEY: json.dumps(old)}), real, "b", [KEY]) == ([KEY], [])
    assert lam.ddb.items["CAR-001"]["speed_kmph"] == 80.0


def test_unreadable_record_is_kept_not_deleted():
    s3 = FakeS3({KEY: json.dumps({"requestContext": {}})})
    assert rf.replay(s3, FakeLambda({"batchItemFailures": []}), "b", [KEY]) == ([], [KEY])
    assert KEY in s3.objects
