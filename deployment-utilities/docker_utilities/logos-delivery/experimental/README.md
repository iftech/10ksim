# Historical candidate patches — excluded from the baseline

These files were used in the local `discovery-lab.2` candidate. They are retained
for separate review and are not copied, compiled, or applied by `Dockerfile.discovery`.

- `discovery-admission.patch` bypasses admission waiting in laboratory mode.
- `discovery-startup.patch` changes advertisement startup ordering and peer budgets.
- `discovery-placement.patch` triggers additional registration after table bootstrap.
- The two Nim test files exercise those candidate changes.

Those tests demonstrate the changed behavior, not that the original implementation
violates its specification. Applying these patches changes the benchmarked implementation.
The default-admission experiment uses the service-name adapter in the parent directory.
The faster variant additionally sets just the two admission defaults to zero. Both
preserve upstream startup, placement, maintenance, waiting bounds and connection management.
