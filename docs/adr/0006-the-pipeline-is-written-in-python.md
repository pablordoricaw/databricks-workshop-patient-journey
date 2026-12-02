# The pipeline is written in Python

The pipeline code is Python, using the `pyspark.pipelines` API, not SQL. Participants should not come away thinking that declarative pipelines are a SQL thing and that Python means writing Spark DataFrame code: writing the pipeline in Python shows that the declarative layer (tables, flows, expectations, change data capture) sits a level above DataFrame code, whatever the language. SQL would have been just as capable; this is a deliberate teaching choice, not a technical one.
