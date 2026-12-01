# End-to-end smoke test: sends ONE event with a unique trace id through the whole pipeline and finds it again at every stage.
#
#   make smoke
#   python3 scripts/smoke-test.py --save evidence/step6-smoke-response.json     (also saves the complete REST answer)
#
#   1. The edge producer (the container on this computer) sends one event THROUGH THE WIREGUARD TUNNEL: a copy of the first dataset row with
#      Label SMOKE-TEST and the trace id. Kafka answers with the partition and the offset where it stored the event.
#      (--from cloud sends it from a pod inside the cluster instead: a Job, producer/smoke/job-smoke.yaml. That tests the cloud site alone.)
#   2. The test reads that exact message back from the Kafka topic (kafka-console-consumer inside the Kafka pod, on its administration listener).
#   3. It looks for the processor's log line with the same trace id, partition and offset.
#   4. It asks MongoDB for the record (mongosh inside the MongoDB pod, over TLS, as the administrator).
#   5. It calls the REST API from the edge container, so through the tunnel, over HTTPS with the login: GET /events/<trace id>.
# The producer and the processor reach Kafka over TLS with their client certificates, and the processor reaches MongoDB over TLS with its own
# account, so a pass also proves that all of that works. The only change to the stack is one more record in MongoDB. The trace id is new on every run.

import argparse
import json
import sys
import time
import traceback

import ca4lib as lib


def say(text):
    print("      " + text)


def ready_count(component):
    return len([p for p in lib.pipeline_pods(component) if lib.pod_is_ready(p)])


# The consumer group's position in every partition, once it has caught up with the end of the log (or None if it has not).
def caught_up(group):
    rows = lib.kafka_group_lag(group)
    return rows if rows and all(r[3] == 0 for r in rows) else None


parser = argparse.ArgumentParser(description="Send one tagged event through the pipeline and find it at every stage.")
parser.add_argument("--from", dest="origin", choices=["edge", "cloud"], default="edge", help="where the event is sent from: the edge container through the tunnel (default), or a pod in the cluster")
parser.add_argument("--save", metavar="FILE", help="write the complete REST answer to this file")
parser.add_argument("--wait", type=int, default=60, help="seconds to wait for the processor to store the event (default 60)")
args = parser.parse_args()

started = time.monotonic()
print("Smoke test: one tagged event through the whole pipeline (namespace " + lib.NS + ")")

try:
    # ------------------------------------------------------------ 1. is the stack running?
    print("\n[1/6] The stack is running")
    problems = lib.stack_problems()

    if problems:
        raise lib.Fail("the stack is not ready: " + ", ".join(problems) + ". Run:  make status   (and  make diagnose  if a pod is stuck)")

    topic = lib.config_value("pipeline-config", "KAFKA_TOPIC")
    group = lib.config_value("processor-config", "CONSUMER_GROUP")
    say("kafka-0 and mongo-0 are ready; " + str(ready_count("processor")) + " processor pod and " + str(ready_count("restapi")) + " REST API pods are ready")

    # The REST step (and the default sender) use the edge containers: the REST API is reachable only through the tunnel.
    if not lib.edge_running():
        raise lib.Fail("the edge containers are not running, and the REST API can only be reached through the tunnel. Run:  make edge-up")

    say("the edge containers are running")

    # ------------------------------------------------------------ 2. send the event
    print("\n[2/6] Send one event with a unique trace id, from the " + ("edge site, through the tunnel" if args.origin == "edge" else "cloud site (a pod in the cluster)"))
    trace = lib.new_trace_id()
    say("trace id: " + trace)
    sent = lib.send_event_from_edge(trace) if args.origin == "edge" else lib.send_event(trace)
    say("the producer finished after " + str(round(sent["seconds"])) + " s and printed:")
    say("  " + sent["log"])
    say("Kafka stored the event in partition " + str(sent["partition"]) + " at offset " + str(sent["offset"]) + " of topic " + sent["topic"])

    if sent["topic"] != topic:
        raise lib.Fail("the producer wrote to topic " + sent["topic"] + ", but KAFKA_TOPIC in the ConfigMap is " + topic)

    # ------------------------------------------------------------ 3. is it in Kafka?
    print("\n[3/6] Kafka holds it")
    message = lib.kafka_read(topic, sent["partition"], sent["offset"])
    say("read back from partition " + str(sent["partition"]) + ", offset " + str(sent["offset"]) + " with kafka-console-consumer:")
    say("  " + json.dumps(lib.trimmed(message)))

    if message.get("trace_id") != trace or message.get("Label") != "SMOKE-TEST":
        raise lib.Fail("the message at that place is not ours: trace_id=" + str(message.get("trace_id")) + ", Label=" + str(message.get("Label")))

    shape, ends = lib.kafka_topic_shape(topic), lib.kafka_end_offsets(topic)

    if shape and ends:
        say("topic " + topic + ": " + str(shape[0]) + " partitions, replication factor " + str(shape[1]) + ", " + str(sum(ends.values())) + " messages in total (" + " + ".join(str(ends[p]) for p in sorted(ends)) + ")")
    else:
        say("(the topic summary is not available: the Kafka tools did not answer)")

    # ------------------------------------------------------------ 4. did the processor read it?
    print("\n[4/6] The processor read it and stored it")
    line, _ = lib.wait_for(lambda: lib.processor_log_line(trace), args.wait, interval=3)

    if not line:
        raise lib.Fail("no processor log line with trace_id=" + trace + " after " + str(args.wait) + " s. Run:  make logs   and look for errors")

    say(line)
    record = lib.find_json_line(line, "stored", trace)[1]

    if record is None or (record.get("partition"), record.get("offset")) != (sent["partition"], sent["offset"]):
        raise lib.Fail("the processor stored the event from another place in Kafka than the one the producer reported")

    say("it is the same partition and offset that the producer was told")
    rows = lib.wait_for(lambda: caught_up(group), 30, interval=3)[0] or lib.kafka_group_lag(group)

    if rows:
        say("consumer group " + group + ": " + ", ".join("partition " + str(r[0]) + " at " + str(r[1]) + " of " + str(r[2]) + " (behind: " + str(r[3]) + ")" for r in rows))
    else:
        say("(the consumer group summary is not available)")

    # ------------------------------------------------------------ 5. is it in MongoDB?
    print("\n[5/6] MongoDB holds the record")
    record = lib.mongo_lookup(trace)

    if record.get("found") != 1 or not record.get("doc"):
        raise lib.Fail("MongoDB has " + str(record.get("found")) + " records with this trace id, expected exactly 1")

    say("1 record with this trace id: " + json.dumps(lib.trimmed(record["doc"])))
    say("the collection holds " + str(record["total"]) + " records in total")

    # ------------------------------------------------------------ 6. can the REST API return it?
    print("\n[6/6] The REST API returns it, through the tunnel")
    status, body = lib.rest_get_edge("/events/" + trace)
    say("GET /events/" + trace + "    (HTTPS, node port " + lib.config_file("rest_node_port", "30080") + " of the server, called from the edge container, so through the tunnel; the login is read from the Secret restapi-login, the password is not printed)")

    if status is None:
        raise lib.Fail("the REST API did not answer: " + body + ". Run:  make tunnel-status   (it says where the connection breaks)")

    try:
        answer = json.loads(body)
    except ValueError:
        raise lib.Fail("the REST API answered HTTP " + str(status) + " with something that is not JSON: " + body.strip()[:200])

    say("answer: HTTP " + str(status))

    if status == 200 and answer.get("event"):
        say("  " + json.dumps({"found": answer.get("found"), "event": lib.trimmed(answer["event"])}))
    else:
        say("  " + body.strip()[:300])

    if status != 200 or not answer.get("found") or answer.get("event", {}).get("trace_id") != trace:
        raise lib.Fail("the REST API did not return our event (HTTP " + str(status) + "), although MongoDB holds it (stage 5 above). Run:  make diagnose   and look at the restapi pods")

    if args.save:
        with open(args.save, "w") as f:
            json.dump(answer, f, indent=2)
            f.write("\n")

        say("the complete answer (" + str(len(answer["event"])) + " fields) is saved in " + args.save)

    status, body = lib.rest_get_edge("/stats")
    say("GET /stats  ->  HTTP " + str(status) + " " + body.strip())

except lib.Fail as problem:
    print("\nRESULT: FAIL - " + str(problem))
    sys.exit(1)
except Exception:
    traceback.print_exc()
    print("\nRESULT: FAIL - the test itself broke (see the error above). Paste it to your assistant.")
    sys.exit(1)

print("\nRESULT: PASS - event " + trace + " went " + ("edge producer -> tunnel -> " if args.origin == "edge" else "producer -> ") + "Kafka (partition " + str(sent["partition"]) + ", offset " + str(sent["offset"]) + ") -> processor -> MongoDB -> REST API in " + str(round(time.monotonic() - started)) + " s")
print("        To follow the same event through the logs of every program (needs the monitoring):  make logs-trace TRACE=" + trace)
