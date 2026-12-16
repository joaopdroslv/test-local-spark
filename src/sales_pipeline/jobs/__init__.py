"""Job entrypoints of the pipeline, by layer: jobs/<layer>/<table>.py builds that table
(s3a://<layer>/<table>). One main() per job, owning all I/O (Spark session, reads, writes)."""
