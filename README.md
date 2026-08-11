Step 1 — Prerequisites + Plan

!/bin/bash
scripts/analytics-precheck.sh
set -euo pipefail

PASS=0; FAIL=0

check() {
  local desc=$1 cmd=$2
  if eval "$cmd" &>/dev/null; then
    echo "✅ $desc"; ((PASS++))
  else
    echo "❌ $desc"; ((FAIL++))
  fi
}

check "kafka running"         "kubectl get pods -n kafka | grep Running"
check "redshift reachable"    "aws redshift describe-clusters --cluster-identifier placemux-analytics | jq -e '.Clusters[0].ClusterStatus==\"available\"'"
check "s3 landing bucket"     "aws s3 ls s3://placemux-analytics-landing"
check "prometheus healthy"    "curl -sf http://prometheus:9090/-/healthy"
check "production events"     "curl -sf https://prod.placemux.com/health"
check "aws glue available"    "aws glue get-databases | jq -e '.DatabaseList | length >= 0'"
check "kinesis stream"        "aws kinesis describe-stream --stream-name placemux-events | jq -e '.StreamDescription.StreamStatus==\"ACTIVE\"'"
 docs/analytics-plan.md

Stage A — The bar
Analytics data arrives complete and on time, and you are
alerted before an analyst notices a gap.

 Blast radius

| Stage | What changes              | Blast radius                      | Rollback                        |
|-------|---------------------------|-----------------------------------|---------------------------------|
| B     | Event pipeline + Kinesis  | Missed events if mis-configured   | Disable producer, replay from S3|
| C     | Monitoring + alerts       | False positives during tuning     | kubectl apply previous rules    |
| D     | Replay + backfill scripts | Duplicate events if run twice     | Idempotent upsert prevents dupes|
| E     | Live demo on prod         | Brief pipeline pause during break | Run backfill script             |
echo ""
echo "=== $PASS passed, $FAIL failed ==="
[ $FAIL -eq 0 ] || exit 1
bash scripts/analytics-precheck.sh

Step 2 — Event pipeline (Stage B)

 src/analytics/producer.js
const { KinesisClient, PutRecordsCommand } = require('@aws-sdk/client-kinesis');

const kinesis = new KinesisClient({ region: process.env.AWS_REGION });
const STREAM  = process.env.KINESIS_STREAM;
const BATCH   = 500;

const buffer  = [];
let   flushing = false;

const emit = async (event) => {
  buffer.push({
    Data:         Buffer.from(JSON.stringify({
      ...event,
      emitted_at:  new Date().toISOString(),
      schema_version: 1
    })),
    PartitionKey: event.tenant_id || 'global'
  });
  if (buffer.length >= BATCH) await flush();
};

const flush = async () => {
  if (flushing || buffer.length === 0) return;
  flushing = true;
  const batch = buffer.splice(0, BATCH);
  try {
    const res = await kinesis.send(new PutRecordsCommand({
      StreamName: STREAM,
      Records:    batch
    }));
    if (res.FailedRecordCount > 0) {
      const failed = batch.filter((_, i) => res.Records[i].ErrorCode);
      buffer.unshift(...failed);
    }
  } finally {
    flushing = false;
  }
};

setInterval(flush, 1000);
module.exports = { emit, flush };
-- migrations/analytics/001_events.sql
CREATE TABLE IF NOT EXISTS events (
  id          BIGINT IDENTITY PRIMARY KEY,
  event       VARCHAR(100) NOT NULL,
  tenant_id   VARCHAR(36)  NOT NULL,
  user_id     VARCHAR(36),
  payload     SUPER,
  ts          TIMESTAMP    NOT NULL,
  ingested_at TIMESTAMP    NOT NULL DEFAULT GETDATE(),
  UNIQUE (event, tenant_id, ts)
)
DISTKEY(tenant_id)
SORTKEY(ts);

CREATE TABLE IF NOT EXISTS pipeline_health (
  checked_at   TIMESTAMP NOT NULL DEFAULT GETDATE(),
  event_type   VARCHAR(100),
  record_count INTEGER,
  latest_ts    TIMESTAMP,
  lag_seconds  INTEGER
);
-- migrations/analytics/001_events.sql
CREATE TABLE IF NOT EXISTS events (
  id          BIGINT IDENTITY PRIMARY KEY,
  event       VARCHAR(100) NOT NULL,
  tenant_id   VARCHAR(36)  NOT NULL,
  user_id     VARCHAR(36),
  payload     SUPER,
  ts          TIMESTAMP    NOT NULL,
  ingested_at TIMESTAMP    NOT NULL DEFAULT GETDATE(),
  UNIQUE (event, tenant_id, ts)
)
DISTKEY(tenant_id)
SORTKEY(ts);

CREATE TABLE IF NOT EXISTS pipeline_health (
  checked_at   TIMESTAMP NOT NULL DEFAULT GETDATE(),
  event_type   VARCHAR(100),
  record_count INTEGER,
  latest_ts    TIMESTAMP,
  lag_seconds  INTEGER
);
terraform apply -var-file="terraform.tfvars"
kubectl apply -f k8s/production/analytics-consumer.yaml

kubectl create secret generic analytics-secrets \
  --from-literal=KINESIS_STREAM=placemux-events \
  --from-literal=ANALYTICS_BUCKET=placemux-analytics-landing-prod \
  --from-literal=REDSHIFT_URL=<redshift-url> \
  -n production

Step 3 — Pipeline monitoring (Stage C)

src/analytics/monitor.py
import boto3, psycopg2, json, os
from datetime import datetime, timedelta

cloudwatch = boto3.client('cloudwatch', region_name=os.environ['AWS_REGION'])
conn       = psycopg2.connect(os.environ['REDSHIFT_URL'])

FRESHNESS_THRESHOLD = 300
VOLUME_DROP_PCT     = 0.30
EXPECTED_EVENTS     = {
    'job_view':        100,
    'search':          200,
    'payment':         20,
    'document_upload': 50
}

def check_freshness():
    cur = conn.cursor()
    cur.execute("""
        SELECT event, MAX(ts) AS latest, EXTRACT(EPOCH FROM (NOW()-MAX(ts))) AS lag
        FROM events
        WHERE ts > NOW() - INTERVAL '1 hour'
        GROUP BY event
    """)
    rows = cur.fetchall()
    cur.close()
    for event, latest, lag in rows:
        cloudwatch.put_metric_data(
            Namespace='PlaceMux/Pipeline',
            MetricData=[{
                'MetricName': 'EventLagSeconds',
                'Dimensions': [{'Name': 'EventType', 'Value': event}],
                'Value': lag,
                'Unit':  'Seconds'
            }]
        )
        if lag > FRESHNESS_THRESHOLD:
            print(json.dumps({'alert': 'freshness', 'event': event, 'lag': lag}))
            
def check_volume():
    cur = conn.cursor()
    cur.execute("""
        SELECT event,
               COUNT(*) FILTER (WHERE ts > NOW() - INTERVAL '1 hour')  AS current_hour,
               COUNT(*) FILTER (WHERE ts BETWEEN NOW() - INTERVAL '2 hours'
                                             AND NOW() - INTERVAL '1 hour') AS prev_hour
        FROM events GROUP BY event
    """)
    rows = cur.fetchall()
    cur.close()
    for event, current, prev in rows:
        if prev > 0:
            drop = (prev - current) / prev
            cloudwatch.put_metric_data(
                Namespace='PlaceMux/Pipeline',
                MetricData=[{
                    'MetricName': 'VolumeDropPct',
                    'Dimensions': [{'Name': 'EventType', 'Value': event}],
                    'Value': drop * 100,
                    'Unit':  'Percent'
                }]
            )
            if drop > VOLUME_DROP_PCT:
                print(json.dumps({'alert': 'volume_drop', 'event': event, 'drop_pct': drop}))

def check_schema():
    cur = conn.cursor()
    cur.execute("""
        SELECT event,
               JSON_EXTRACT_PATH_TEXT(payload::varchar, 'schema_version') AS version,
               COUNT(*) AS count
        FROM events
        WHERE ts > NOW() - INTERVAL '1 hour'
        GROUP BY event, version
    """)
    rows = cur.fetchall()
    cur.close()
    versions = {}
    for event, version, count in rows:
        if event not in versions:
            versions[event] = set()
        versions[event].add(version)
    for event, vs in versions.items():
        if len(vs) > 1:
            print(json.dumps({'alert': 'schema_drift', 'event': event, 'versions': list(vs)}))

if __name__ == '__main__':
    import time
    while True:
        check_freshness()
        check_volume()
        check_schema()
        time.sleep(60)
# infra/modules/analytics/alerts.tf
resource "aws_cloudwatch_metric_alarm" "freshness" {
  alarm_name          = "${var.app_name}-pipeline-freshness"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "EventLagSeconds"
  namespace           = "PlaceMux/Pipeline"
  period              = 60
  statistic           = "Maximum"
  threshold           = 300
  alarm_actions       = [var.sns_topic_arn]
  alarm_description   = "Pipeline freshness > 5min"
}

resource "aws_cloudwatch_metric_alarm" "volume_drop" {
  alarm_name          = "${var.app_name}-pipeline-volume"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 2
  metric_name         = "VolumeDropPct"
  namespace           = "PlaceMux/Pipeline"
  period              = 60
  statistic           = "Maximum"
  threshold           = 30
  alarm_actions       = [var.sns_topic_arn]
  alarm_description   = "Event volume dropped >30%"
}

resource "aws_cloudwatch_metric_alarm" "kinesis_lag" {
  alarm_name          = "${var.app_name}-kinesis-lag"
  comparison_operator = "GreaterThanThreshold"
  evaluation_periods  = 3
  metric_name         = "GetRecords.IteratorAgeMilliseconds"
  namespace           = "AWS/Kinesis"
  period              = 60
  statistic           = "Maximum"
  threshold           = 60000
  dimensions          = { StreamName = aws_kinesis_stream.events.name }
  alarm_actions       = [var.sns_topic_arn]
  alarm_description   = "Kinesis consumer lag >60s"
}
kubectl apply -f k8s/production/analytics-monitor.yaml
terraform apply -var-file="terraform.tfvars"

Step 4 — Replay + backfill (Stage D)

 src/analytics/backfill.py
import boto3, json, os, sys, psycopg2
from datetime import datetime, timedelta

s3   = boto3.client('s3')
conn = psycopg2.connect(os.environ['REDSHIFT_URL'])
BUCKET = os.environ['ANALYTICS_BUCKET']

def list_s3_keys(from_dt, to_dt):
    keys = []
    current = from_dt
    while current <= to_dt:
        prefix = f"raw/{current.strftime('%Y/%m/%d/%H')}/"
        paginator = s3.get_paginator('list_objects_v2')
        for page in paginator.paginate(Bucket=BUCKET, Prefix=prefix):
            for obj in page.get('Contents', []):
                keys.append(obj['Key'])
        current += timedelta(hours=1)
    return keys

def replay_key(key):
    obj     = s3.get_object(Bucket=BUCKET, Key=key)
    lines   = obj['Body'].read().decode().strip().split('\n')
    records = [json.loads(l) for l in lines if l]
    cur = conn.cursor()
    inserted = 0
    skipped  = 0
    for r in records:
        cur.execute("""
            INSERT INTO events (event, tenant_id, user_id, payload, ts, ingested_at)
            VALUES (%s, %s, %s, %s, %s, NOW())
            ON CONFLICT (event, tenant_id, ts) DO NOTHING
        """, (r['event'], r['tenant_id'], r.get('user_id'), json.dumps(r), r['ts']))
        if cur.rowcount:
            inserted += 1
        else:
            skipped += 1
    conn.commit()
    cur.close()
    return inserted, skipped

def backfill(from_str, to_str):
    from_dt = datetime.fromisoformat(from_str)
    to_dt   = datetime.fromisoformat(to_str)
    print(json.dumps({'backfill_start': from_str, 'backfill_end': to_str}))
    keys = list_s3_keys(from_dt, to_dt)
    print(json.dumps({'keys_found': len(keys)}))
    total_inserted = 0
    total_skipped  = 0
    for key in keys:
        ins, skip = replay_key(key)
        total_inserted += ins
        total_skipped  += skip
        print(json.dumps({'key': key, 'inserted': ins, 'skipped': skip}))
    print(json.dumps({
        'backfill_complete': True,
        'total_inserted': total_inserted,
        'total_skipped':  total_skipped,
        'keys_processed': len(keys)
    }))

if __name__ == '__main__':
    backfill(sys.argv[1], sys.argv[2])
!/bin/bash
 scripts/run-backfill.sh
set -euo pipefail

FROM_DT=$1
TO_DT=$2

echo "=== backfilling $FROM_DT → $TO_DT ==="

kubectl create job backfill-$(date +%s) \
  --from=cronjob/analytics-consumer \
  -n production \
  --dry-run=client -o yaml \
  | kubectl set env --local -f - \
    FROM_DT=$FROM_DT TO_DT=$TO_DT \
  | kubectl apply -f -

JOB=$(kubectl get jobs -n production \
  --sort-by=.metadata.creationTimestamp \
  -o jsonpath='{.items[-1].metadata.name}')

kubectl logs -f job/$JOB -n production

Step 5 — End-to-end demo (Stage E)

!/bin/bash
 scripts/analytics-demo.sh
set -euo pipefail

echo "=== 1. pre-check ==="
bash scripts/analytics-precheck.sh

echo "=== 2. emit real events ==="
for event in job_view search payment document_upload; do
  curl -sf -X POST https://prod.placemux.com/dev/emit-test-event \
    -H "Authorization: Bearer $TOKEN" \
    -d "{\"event\":\"$event\",\"tenant_id\":\"$TENANT_ID\"}"
done
sleep 5

echo "=== 3. verify events in kinesis ==="
aws kinesis get-records \
  --shard-iterator $(aws kinesis get-shard-iterator \
    --stream-name placemux-events \
    --shard-id shardId-000000000000 \
    --shard-iterator-type LATEST \
    | jq -r '.ShardIterator') \
  | jq '.Records | length'

echo "=== 4. verify events in redshift ==="
sleep 30
psql $REDSHIFT_URL -c \
  "SELECT event, COUNT(*) FROM events
   WHERE ts > NOW() - INTERVAL '5 minutes'
   GROUP BY event;"

echo "=== 5. verify S3 landing ==="
aws s3 ls s3://placemux-analytics-landing-prod/raw/ --recursive | tail -5

echo "=== 6. break pipeline ==="
kubectl scale deployment analytics-consumer --replicas=0 -n production
echo "consumer stopped — events accumulating in kinesis"
sleep 120

echo "=== 7. verify freshness alert ==="
aws cloudwatch describe-alarms \
  --alarm-names placemux-pipeline-freshness \
  | jq '.MetricAlarms[0] | {name:.AlarmName,state:.StateValue}'

echo "=== 8. backfill the gap ==="
kubectl scale deployment analytics-consumer --replicas=2 -n production
FROM=$(date -u -d '5 minutes ago' +%Y-%m-%dT%H:%M:%S)
TO=$(date -u +%Y-%m-%dT%H:%M:%S)
bash scripts/run-backfill.sh $FROM $TO

echo "=== 9. verify gap closed ==="
psql $REDSHIFT_URL -c \
  "SELECT event, COUNT(*), MAX(ts) AS latest
   FROM events
   WHERE ts > NOW() - INTERVAL '10 minutes'
   GROUP BY event
   ORDER BY event;"

echo "=== 10. schema drift test ==="
curl -sf -X POST https://prod.placemux.com/dev/emit-test-event \
  -H "Authorization: Bearer $TOKEN" \
  -d '{"event":"job_view","tenant_id":"'$TENANT_ID'","schema_version":2,"new_field":"test"}'
sleep 65
kubectl logs -l app=analytics-monitor -n production --tail=10 | grep schema_drift

echo "=== 11. volume drop test ==="
kubectl scale deployment my-app --replicas=0 -n production
sleep 65
aws cloudwatch describe-alarms \
  --alarm-names placemux-pipeline-volume \
  | jq '.MetricAlarms[0].StateValue'
kubectl scale deployment my-app --replicas=3 -n production
bash scripts/analytics-demo.sh

Expected output:

pre-check         all passed ✅
events emitted    4 event types sent
kinesis           records.length > 0
redshift          rows per event type visible
s3 landing        .json files present under raw/
pipeline break    consumer scaled to 0
freshness alert   StateValue=ALARM within 5min
backfill          total_inserted > 0, total_skipped = 0 (idempotent)
gap closed        all event types present, latest_ts recent
schema drift      alert logged for schema_version=2
volume drop       ALARM when producer stopped

<img width="1536" height="1024" alt="ss3006" src="https://github.com/user-attachments/assets/60fe367f-94a6-4a7a-9889-5f866bd96db4" />
