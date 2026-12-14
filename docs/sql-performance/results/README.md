# Comparison results

One folder per comparison run, named `<date>-<etl>-<site>`, holding the files compare-engines writes
([what they contain](../../../tools/compare-engines/README.md#compare)):

- `compare.tsv`: one line per job: status, row counts, checksums and milliseconds on each side.
- `statements-compare.tsv`: each statement's time on each side, biggest difference first. Quoted
  strings in the SQL are replaced by `?`.
- `summary.txt`: counts per status, commits, server versions and settings that differ, dates.
- `README.md`: what was compared, and with which settings.

They hold no data from the databases. Older runs stay when newer ones are added.
