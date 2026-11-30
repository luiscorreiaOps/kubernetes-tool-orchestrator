# GetStandard validator

The service KTO calls to run the deterministic checks of
[GetStandard](../../docs/features/get-standard.md) profiles.

- `validator.py`: the HTTP service (Python 3.12+, standard library only)
- `test_validator.py`: tests with a scripted runner, 100% line and branch coverage
- `Dockerfile`: the image, with pinned checks from `package.json` and Semgrep
- `rules/frontend-react/`: an example profile

## Contract

`POST /v1/validate` with `X-KTO-Standard-Token` and
`{"profile": "frontend-react", "checks": ["eslint", "semgrep"], "files": [{"path": "src/App.tsx", "content": "…"}]}`
answers `{"checks": [...], "violations": [{"file", "line", "column", "check", "rule", "severity", "message"}]}`.
`GET /healthz` answers 200. Errors: 400 invalid request, 401 token, 411/413
body, 429 busy, 500 `rules_missing`, 502 a check failed or produced invalid
output, 503 token file unavailable, 504 a check timed out.

## Profiles

One folder per profile under `STANDARDS_RULES_DIR` (default
`/etc/kto-standards`), with the rules file of each check the profile uses:

| Check | Rules file |
| --- | --- |
| `eslint` | `eslint.config.mjs` (flat config; import plugins by name) |
| `prettier` | `.prettierrc.json` |
| `html-validate` | `.htmlvalidate.json` |
| `stylelint` | `.stylelintrc.json` |
| `semgrep` | `semgrep.yml` |

Plugins are resolved from the pinned packages in the image (`/node_modules`
points at them). To add a plugin, add it to `package.json` and rebuild.

## Configuration

| Variable | Default | Description |
| --- | --- | --- |
| `STANDARDS_TOKEN_FILE` | required | Service token (32+ bytes), the same KTO sends |
| `STANDARDS_RULES_DIR` | `/etc/kto-standards` | Profile folders |
| `STANDARDS_LISTEN` | `0.0.0.0:8080` | Listen address |
| `STANDARDS_CHECK_SECONDS` | 30 | Timeout of each check (1–120) |
| `STANDARDS_MAX_INFLIGHT` | 4 | Concurrent validations (1–32) |
| `STANDARDS_TLS_CERT_FILE`, `STANDARDS_TLS_KEY_FILE` | none | Serve HTTPS (TLS 1.2+) with this certificate and key; set both or neither. KTO then uses an `https://` `validator_url` and trusts the CA through `outbound.ca_file`. |

Run it with no egress, as non-root, a read-only root filesystem and an
`emptyDir` at `/tmp`.

## Tests

```sh
cd examples/standards-validator
python -I -m coverage run --branch --include=validator.py -m unittest discover -s . -p 'test_*.py'
python -I -m coverage report -m --fail-under=100
```
