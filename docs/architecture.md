# Workshop architecture

The source of the workshop's dataflow diagram,
[`assets/diagrams/workshop-dataflow.png`](../assets/diagrams/workshop-dataflow.png), which the
[README](../README.md#workshop-dataflow) and the [lab guide](LAB_GUIDE.md) show. This file is maintainer-only: the
release strips it from `main`, and ships the image.

![Workshop dataflow](../assets/diagrams/workshop-dataflow.png)

## Changing the diagram

The JSON below is in the format of the Databricks architecture diagram skill (`databricks-architecture`). Edit it,
render it with that skill's renderer (`render-arch.mjs`, then check it with `inspect-arch.mjs`), and replace
`assets/diagrams/workshop-dataflow.png` with the new image. Keep the image's alt text in the README and the lab guide in
line with it.

```json
[
  {
    "name": "Workshop dataflow",
    "story": "The workshop's dataflow: the patient and condition CSV files land in a Unity Catalog volume, the pipeline builds bronze, silver and gold from them, every update writes to the pipeline's event log, and the job's second task turns that log into the data quality report. The job, the change batch and the per-participant schemas are out of scope.",
    "aspect": "16:9",
    "theme": "technical",
    "direction": "horizontal",
    "options": {
      "trademarkLogos": false,
      "edgeLabelSize": 14
    },
    "layout": "row",
    "gap": 44,
    "align": "center",
    "nodes": [
      {
        "id": "files",
        "type": "card",
        "title": "Patient and condition CSV files",
        "icon": "file:db/file",
        "size": [
          200,
          110
        ]
      },
      {
        "id": "landing",
        "type": "card",
        "title": "Landing volume",
        "icon": "file:db/folder",
        "size": [
          200,
          110
        ],
        "body": "<span style=\"color:#64748b\">(Unity Catalog)</span>",
        "ai_reasoning": "no volume icon in the bank: the folder is the closest"
      },
      {
        "id": "bronze",
        "type": "card",
        "title": "Bronze",
        "icon": "file:db/table",
        "size": [
          200,
          110
        ],
        "body": "<span style=\"color:#64748b\">raw strings + _metadata</span>"
      },
      {
        "id": "silver",
        "type": "card",
        "title": "Silver",
        "icon": "file:db/table",
        "size": [
          200,
          130
        ],
        "body": "<span style=\"color:#64748b\">typed, validated,<br>SCD Type 2 history</span>"
      },
      {
        "id": "gold",
        "type": "card",
        "title": "Gold",
        "icon": "file:db/table",
        "size": [
          200,
          130
        ],
        "body": "<span style=\"color:#64748b\">patients × conditions,<br>active conditions by city</span>"
      },
      {
        "id": "events",
        "type": "card",
        "title": "Pipeline event log",
        "icon": "file:db/query-history",
        "size": [
          200,
          110
        ]
      },
      {
        "id": "report",
        "type": "card",
        "title": "Data quality report",
        "icon": "file:db/pass-fail-checklist",
        "size": [
          200,
          110
        ],
        "body": "<span style=\"color:#64748b\">HTML, Markdown + notebook</span>",
        "ai_reasoning": "the job's second task writes the report as HTML and as Markdown (out/reports/DATA_QUALITY_REPORT.md), and the lab notebook shows it"
      }
    ],
    "edges": [
      {
        "id": "e1",
        "from": "files",
        "to": "landing",
        "arrow": "end"
      },
      {
        "id": "e2",
        "from": "landing",
        "to": "bronze",
        "arrow": "end"
      },
      {
        "id": "e3",
        "from": "bronze",
        "to": "silver",
        "arrow": "end"
      },
      {
        "id": "e4",
        "from": "silver",
        "to": "gold",
        "arrow": "end"
      },
      {
        "id": "e5",
        "from": "gold",
        "to": "events",
        "arrow": "end",
        "dashed": true,
        "ai_reasoning": "dashed: every pipeline update writes to the event log; it isn't a table the gold layer feeds"
      },
      {
        "id": "e6",
        "from": "events",
        "to": "report",
        "arrow": "end"
      }
    ]
  }
]
```
