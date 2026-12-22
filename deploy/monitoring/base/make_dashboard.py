#!/usr/bin/env python3
"""Generate the Grafana dashboard JSON 「SBA チケット販売」 -> dashboard.json (next to this file)"""
import json
import os
DS = {"type": "prometheus", "uid": "prom"}
def ts(pid, title, x, y, exprs, unit="short", w=8, h=8, stack=False, ymax=None, fill=10):
    return {"id": pid, "type": "timeseries", "title": title, "datasource": DS, "gridPos": {"x": x, "y": y, "w": w, "h": h},
            "fieldConfig": {"defaults": {"unit": unit, "custom": {"lineWidth": 2, "fillOpacity": fill, "showPoints": "never"}, **({"max": ymax} if ymax else {}), "min": 0}, "overrides": []},
            "options": {"legend": {"displayMode": "list", "placement": "bottom", "showLegend": True}, "tooltip": {"mode": "multi"}},
            "targets": [{"refId": chr(65 + i), "datasource": DS, "expr": e, "legendFormat": l, "interval": "2s"} for i, (e, l) in enumerate(exprs)]}
P = [
 ts(1, "リクエスト/秒（k6）", 0, 0, [('sum by (system) (rate(k6_http_reqs_total[6s]))', "{{system}}")], "reqps"),
 ts(2, "レイテンシ p50 / p99（k6）", 8, 0, [('max by (system) (k6_http_req_duration_p99)', "p99 {{system}}"), ('max by (system) (k6_http_req_duration_p50)', "p50 {{system}}")], "s"),
 ts(3, "エラー率（k6, %）", 16, 0, [('100 * (sum by (system) (rate(k6_res_failed_total[6s])) or 0 * sum by (system) (rate(k6_http_reqs_total[6s]))) / sum by (system) (rate(k6_http_reqs_total[6s]))', "{{system}}")], "percent", ymax=100),
 ts(4, "Pod CPU（コア）: PostgreSQL vs PU / API", 0, 8, [('sum by (pod) (rate(container_cpu_usage_seconds_total{namespace="sba-bench",pod=~"pg-.*|pu-.*|api-a-.*"}[30s]))', "{{pod}}")], fill=0),
 ts(5, "Pod メモリ（working set）", 8, 8, [('sum by (pod) (container_memory_working_set_bytes{namespace="sba-bench",pod=~"pg-.*|pu-.*|api-a-.*"})', "{{pod}}")], "bytes", fill=0),
 ts(6, "データポンプの滞留（Redpanda コンシューマラグ, writer）", 16, 8, [('sum(redpanda_kafka_max_offset{redpanda_topic="reservations"}) - sum(redpanda_kafka_consumer_group_committed_offset{redpanda_group="writer"})', "writer lag (件)")]),
 ts(7, "PostgreSQL コミット/秒（TPS）", 0, 16, [('sum by (datname) (rate(pg_stat_database_xact_commit{datname=~"sba_.*"}[10s]))', "{{datname}}")]),
 ts(8, "PostgreSQL 実行中のクエリ数（state=active）", 8, 16, [('sum by (datname) (pg_stat_activity_count{datname=~"sba_.*",state="active"})', "{{datname}}")]),
 ts(9, "HAProxy 応答/秒（コード別）", 16, 16, [('sum by (proxy, code) (rate(haproxy_backend_http_responses_total{proxy=~"be_.*"}[6s]))', "{{proxy}} {{code}}")]),
]
dash = {"uid": "sba-tickets", "title": "SBA チケット販売", "tags": ["sba"], "timezone": "browser", "schemaVersion": 39, "version": 1, "refresh": "",
        "time": {"from": "now-5m", "to": "now"}, "panels": P, "templating": {"list": []}, "annotations": {"list": []}}
with open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "dashboard.json"), "w") as f:
    json.dump(dash, f, ensure_ascii=False, indent=1)
print("ok")
