# Security

The lab is for synthetic data on one computer. Do not point it at live systems or expose its ports.

- Every server and Keeper binds to 127.0.0.1. The lab checks its listeners and stops if it finds any other address.
- Each run generates a random password and writes it in plain text to config files under `.lab/run-*/`. That directory is ignored by git. Do not share it.
- Reports and `run.json` replace the password if it appears in an error. Review them before sharing anyway, along with server logs, which are not redacted.
- `lab setup` downloads two pinned builds from ClickHouse's GitHub releases and checks their SHA-256 before running them. It refuses to run an unexpected file already in place.
- `lab topology` and `lab plan` make no network connections and never execute SQL.

Report vulnerabilities through GitHub's private vulnerability reporting on this repository, not in a public issue.
