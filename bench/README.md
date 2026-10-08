# Flux benchmark testbed

Live Runpod benchmark comparing Flux against croc, scp, rsync, rclone, and a
single-stream baseline for large file transfers.

> Status: scaffolding. See `docs/benchmarks/` for the methodology and report
> once the harness lands.

## Quick start

    cp bench/.env.example bench/.env   # then put your RUNPOD_API_KEY in it
    make bench                         # provisions pods, runs the matrix, tears down

The driver refuses to run without `RUNPOD_API_KEY`, provisions the minimum, and
tears everything down on exit (including on error/interrupt).
