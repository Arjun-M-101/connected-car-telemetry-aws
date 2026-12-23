#!/usr/bin/env python3
"""Prove on the live stack that a failed reading is kept and can be replayed. Takes about 3 minutes.

  python3 scripts/failure_drill.py

It points the state Lambda at a table that does not exist, sends one reading for the test car RT-003, waits until
Lambda gives up and stores the reading in S3, repairs the Lambda, replays the reading, and checks that the car's
state is now in DynamoDB. The Lambda is always repaired at the end, also when a check fails. Run it only on a demo
stack: readings of other cars that arrive during the drill fail as well, and are replayed with it.
"""
import argparse
import json
import sys
import time
from datetime import datetime, timezone

import boto3

from replay_failed import FUNCTION, QUEUE, clear_queue, failed_batches, replay, stack_bucket

CAR = "RT-003"


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--region", default="ap-south-1")
    ap.add_argument("--stack", default="vehicle-telemetry")
    a = ap.parse_args()
    session = boto3.Session(region_name=a.region)
    s3, lam, sqs, ddb = (session.client(name) for name in ("s3", "lambda", "sqs", "dynamodb"))
    endpoint = session.client("iot").describe_endpoint(endpointType="iot:Data-ATS")["endpointAddress"]
    iot = session.client("iot-data", endpoint_url=f"https://{endpoint}")
    bucket, results = stack_bucket(session, a.stack), []

    def check(name, passed, detail=""):
        results.append(bool(passed))
        print(f"  [{'PASS' if passed else 'FAIL'}] {name}" + (f"  ({detail})" if detail else ""), flush=True)

    def set_table(variables):
        lam.update_function_configuration(FunctionName=FUNCTION, Environment={"Variables": variables})
        lam.get_waiter("function_updated_v2").wait(FunctionName=FUNCTION)
        time.sleep(15)      # let running copies with the old setting finish

    good = lam.get_function_configuration(FunctionName=FUNCTION)["Environment"]["Variables"]
    table = "vehicle-latest-state"
    if good["TABLE"] != table:
        sys.exit(f"The state Lambda points at {good['TABLE']!r}, not {table!r}. Deploy the stack again first.")
    ddb.delete_item(TableName=table, Key={"vehicle_id": {"S": CAR}})
    before = set(failed_batches(s3, bucket))
    sent = datetime.now(timezone.utc).isoformat(timespec="seconds")
    reading = {"vehicle_id": CAR, "event_time": sent, "tyre_fl_psi": 33.0, "tyre_fr_psi": 33.0, "tyre_rl_psi": 33.0,
               "tyre_rr_psi": 33.0, "speed_kmph": 42.0, "fuel_level_pct": 60.0}
    new = []
    try:
        print("1. Breaking the state Lambda on purpose and sending one reading ...", flush=True)
        set_table({**good, "TABLE": table + "-drill"})
        iot.publish(topic=f"vehicles/{CAR}/telemetry", qos=1, payload=json.dumps(reading))
        for _ in range(40):
            new = [key for key in failed_batches(s3, bucket) if key not in before]
            if new:
                break
            time.sleep(6)
        check("the failed reading was stored in S3", new, f"{len(new)} batch(es)")
    finally:
        print("2. Repairing the state Lambda ...", flush=True)
        set_table(good)
    check("the car has no state yet", "Item" not in ddb.get_item(TableName=table, Key={"vehicle_id": {"S": CAR}},
                                                                 ConsistentRead=True))
    url = sqs.get_queue_url(QueueName=QUEUE)["QueueUrl"]
    waiting = 0
    for _ in range(40):      # S3 needs up to 5 minutes after the first deployment before it sends events
        waiting = int(sqs.get_queue_attributes(QueueUrl=url, AttributeNames=["ApproximateNumberOfMessages"])
                      ["Attributes"]["ApproximateNumberOfMessages"])
        if waiting:
            break
        time.sleep(6)
    check("the queue that drives the alarm has a message", waiting > 0, f"{waiting} message(s)")

    print("3. Replaying ...", flush=True)
    done, still_failing = replay(s3, lam, bucket, [key for key in failed_batches(s3, bucket) if key not in before])
    clear_queue(sqs, done)
    check("every stored batch was replayed", done and not still_failing)
    item = ddb.get_item(TableName=table, Key={"vehicle_id": {"S": CAR}}, ConsistentRead=True).get("Item", {})
    check("the reading is now the car's latest state", item.get("event_time", {}).get("S") == sent
          and float(item.get("speed_kmph", {}).get("N", 0)) == 42.0)
    print("\nRESULT: " + ("ALL CHECKS PASSED" if all(results) else "SOME CHECKS FAILED (see above)"))
    return 0 if all(results) else 1


if __name__ == "__main__":
    sys.exit(main())
