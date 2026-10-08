RUN := uv run --with 'runpod>=1.12.0' python

.PHONY: test bench bench-smoke bench-down

test:
	go test -race ./...

# Full live benchmark on Runpod (provisions pods, runs the matrix, tears down).
bench:
	set -a; . bench/.env; set +a; $(RUN) bench/run.py

# Cheap de-risk run: tiny payload, flux+scp only, same-DC, 1 rep.
bench-smoke:
	set -a; . bench/.env; set +a; $(RUN) bench/run.py --smoke

# Safety net: terminate any leftover flux-bench-* pods.
bench-down:
	set -a; . bench/.env; set +a; $(RUN) bench/down.py
