"""Tools run by hand now and then (checks, profiling), not part of the pipeline: nothing
schedules them and no job reads what they produce. A tool's own code lives with it, never
in the pipeline's transforms / sources / schemas; a tool of more than one module is a
package, run through its __main__.py."""
