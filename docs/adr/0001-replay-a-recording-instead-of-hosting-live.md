# Show a Replay of a real Run instead of hosting the stack live

The portfolio site is static (GitHub Pages) and StarRocks, SeaTunnel and Elasticsearch together need several GB of RAM, so a live public demo would mean a paid server or exposing a home machine, plus upkeep. Instead, the stack runs locally or in Codespaces, a Run is captured as a Recording, and the site plays that Recording back as a Replay. Every number shown in a Replay must come from a real Recording and be labelled as recorded; anyone who doubts it can run the stack from the repo.

## Considered Options

- Live hosted stack: rejected for cost, uptime and exposure.
- Codespaces only: kept as the "run it yourself" path, but too slow and login-gated to be what recruiters see.
