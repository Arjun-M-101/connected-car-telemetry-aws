#!/usr/bin/env python3
"""Send the readings that failed every retry through the state Lambda again.

  python3 scripts/replay_failed.py --list    show what is waiting, change nothing
  python3 scripts/replay_failed.py           replay it

Fix the cause first (see /aws/lambda/vehicle-telemetry-state). Lambda keeps each failed batch, with the complete
readings, in s3://<bucket>/aws/lambda/. A batch is removed only after the Lambda accepted every reading in it, so
this is safe to run again. Replaying old readings is safe too: the state Lambda ignores a reading that is older
than the state it already has. The history table is not affected, because Firehose reads the stream separately.
"""
import argparse
import json
import sys

import boto3

PREFIX = "aws/lambda/"
FUNCTION = "vehicle-telemetry-state"
QUEUE = "vehicle-telemetry-state-dlq"


def failed_batches(s3, bucket):
    pages = s3.get_paginator("list_objects_v2").paginate(Bucket=bucket, Prefix=PREFIX)
    return [item["Key"] for page in pages for item in page.get("Contents", [])]


def event_of(record):
    """The stored payload is the original Lambda event as an escaped JSON string."""
    payload = record.get("payload")
    return json.loads(payload) if isinstance(payload, str) else payload


def replay(s3, lam, bucket, keys, function=FUNCTION):
    """Returns (keys that were accepted completely and removed, keys that still fail)."""
    done, still_failing = [], []
    for key in keys:
        event = event_of(json.loads(s3.get_object(Bucket=bucket, Key=key)["Body"].read()))
        if not event or not event.get("Records"):
            print(f"  [SKIP] {key}: no readings inside")
            still_failing.append(key)
            continue
        answer = lam.invoke(FunctionName=function, Payload=json.dumps(event).encode())
        result = json.loads(answer["Payload"].read() or b"null")
        failures = (result or {}).get("batchItemFailures")
        if answer.get("FunctionError") or failures is None or failures:
            print(f"  [FAIL] {key}: kept, {len(failures or event['Records'])} of {len(event['Records'])} readings failed")
            still_failing.append(key)
        else:
            s3.delete_object(Bucket=bucket, Key=key)
            print(f"  [OK]   {key}: {len(event['Records'])} readings replayed")
            done.append(key)
    return done, still_failing


def clear_queue(sqs, done, queue=QUEUE):
    """Remove the queue messages of the replayed batches, which ends the alarm."""
    url, done, removed, empty = sqs.get_queue_url(QueueName=queue)["QueueUrl"], set(done), 0, 0
    while done and empty < 3 and removed < len(done):
        messages = sqs.receive_message(QueueUrl=url, MaxNumberOfMessages=10, WaitTimeSeconds=2,
                                       VisibilityTimeout=20).get("Messages", [])
        empty = 0 if messages else empty + 1
        for message in messages:
            key = json.loads(message["Body"]).get("detail", {}).get("object", {}).get("key")
            if key in done:
                sqs.delete_message(QueueUrl=url, ReceiptHandle=message["ReceiptHandle"])
                removed += 1
    return removed


def stack_bucket(session, stack):
    outputs = session.client("cloudformation").describe_stacks(StackName=stack)["Stacks"][0]["Outputs"]
    return next(o["OutputValue"] for o in outputs if o["OutputKey"] == "Bucket")


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--region", default="ap-south-1")
    ap.add_argument("--stack", default="vehicle-telemetry")
    ap.add_argument("--list", action="store_true", help="only show what is waiting")
    a = ap.parse_args()
    session = boto3.Session(region_name=a.region)
    s3, bucket = session.client("s3"), stack_bucket(session, a.stack)
    keys = failed_batches(s3, bucket)
    print(f"{len(keys)} failed batch(es) in s3://{bucket}/{PREFIX}")
    if a.list or not keys:
        print("\n".join(f"  {key}" for key in keys))
        return 0
    done, still_failing = replay(s3, session.client("lambda"), bucket, keys)
    removed = clear_queue(session.client("sqs"), done)
    print(f"Replayed {len(done)}, still failing {len(still_failing)}, queue messages removed {removed}")
    return 1 if still_failing else 0


if __name__ == "__main__":
    sys.exit(main())
