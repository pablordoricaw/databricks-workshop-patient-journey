# Workshop Lab

Everything you run or edit in the lab is in this folder. Start with the lab notebook, and follow the
[lab guide](../docs/LAB_GUIDE.md) step by step.

```
lab/
├── patient_journey_lab.py       The lab notebook
├── lab_helpers.py               The helpers the lab notebook loads with %run
├── pipeline/
│   ├── transformations/         The pipeline code: 01_bronze.py, 02_silver.py, 03_gold.py
│   └── explorations/            pipeline_event_monitoring: queries over the pipeline event log
└── data_quality_report/         The notebook that builds the data quality report, and dq_report.py
```

- **`patient_journey_lab.py`** is the lab notebook, the one you open and run cell by cell. It creates your schemas
  and landing volume and lands the data. In it you fill in the pipeline and job definitions, run the job and check
  your results. Its last step, which is optional, deletes your lab objects.
- **`lab_helpers.py`** does the work behind the lab notebook's cells: names, schemas, landing the data, checking
  your definitions, creating the pipeline and job, `lab.check()` and the cleanup. You don't need to edit it.
- **`pipeline/transformations/`** holds the Python files your pipeline runs, one per layer (bronze, silver, gold).
  You fill in the exercises in `02_silver.py` and `03_gold.py`. `01_bronze.py` has nothing to fill in.
- **`pipeline/explorations/`** holds a SQL notebook of ad-hoc queries over your pipeline's event log. The pipeline
  doesn't run it: open it when you want to look at the event log yourself.
- **`data_quality_report/`** holds the notebook that your job's second task runs after the pipeline. It reads the
  event log and writes your report to `out/reports/DATA_QUALITY_REPORT.md` in your lab folder. `dq_report.py` holds
  its SQL, HTML and Markdown.

The data you land in Step 4 is in [`data/`](../data), next to this folder.
